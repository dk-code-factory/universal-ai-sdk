package agents

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
)

func capturedCheckpoint(t *testing.T, h *Collaboration) *Checkpoint {
	t.Helper()
	c, err := h.CaptureCheckpoint(context.Background())
	if err != nil || c == nil {
		t.Fatal("certified capture", err)
	}
	copy, err := ReadCheckpoint(bytes.NewReader(c.Bytes()), CheckpointReadLimits{})
	if err != nil || copy.ArtifactDigest() != c.ArtifactDigest() {
		t.Fatal("capture round trip", err)
	}
	return c
}

func TestCheckpointCaptureMissingOwnerAndLimits(t *testing.T) {
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "coverage", "a")
	coordinatorFinishOnCleanup(t, s)
	capturedCheckpoint(t, f.h)
	for _, owner := range []string{"membership", "work", "native", "policy", "failed"} {
		t.Run(owner, func(t *testing.T) {
			f.h.mu.Lock()
			members, works, native := f.h.checkpointOwners.members, f.h.checkpointOwners.works, f.h.checkpointOwners.native
			validator, failed := f.h.coordinator.options.ValidateGrants, f.h.checkpointOwners.failed
			switch owner {
			case "membership":
				f.h.checkpointOwners.members = nil
			case "work":
				f.h.checkpointOwners.works = nil
			case "native":
				f.h.checkpointOwners.native = nil
			case "policy":
				f.h.coordinator.options.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
			case "failed":
				f.h.checkpointOwners.failed = true
			}
			f.h.mu.Unlock()
			restore := func() {
				f.h.mu.Lock()
				f.h.checkpointOwners.members, f.h.checkpointOwners.works, f.h.checkpointOwners.native = members, works, native
				f.h.coordinator.options.ValidateGrants, f.h.checkpointOwners.failed = validator, failed
				f.h.mu.Unlock()
			}
			t.Cleanup(restore)
			c, err := f.h.CaptureCheckpoint(context.Background())
			if c != nil || !errors.Is(err, ErrCheckpointUnsupported) {
				t.Fatal("missing owner accepted", owner, err)
			}
			restore()
			capturedCheckpoint(t, f.h)
		})
	}
	c, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{ReadLimits: CheckpointReadLimits{MaxBytes: 1024, MaxStringBytes: 1024}})
	if c != nil || !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("capture exceeded caller bound", err)
	}
	capturedCheckpoint(t, f.h)
}

func TestCheckpointCaptureOverlappingCutsAndLineage(t *testing.T) {
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "overlap", "a")
	coordinatorFinishOnCleanup(t, s)
	first, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{StoreID: "destination-a"})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan *Checkpoint, 8)
	failures := make(chan error, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, e := f.h.CaptureCheckpoint(context.Background())
			results <- c
			failures <- e
		}()
	}
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	collabDone(t, joined)
	for range 8 {
		c, err := <-results, <-failures
		if err != nil || c == nil || c.Header().Position != first.Header().Position {
			t.Fatal("overlapping cut", err)
		}
		if _, err := ReadCheckpoint(bytes.NewReader(c.Bytes()), CheckpointReadLimits{}); err != nil {
			t.Fatal(err)
		}
	}
	before := first.Bytes()
	finishPeerSession(s)
	collabReceive(t, f.h.Outcomes())
	next, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{Parent: first})
	if err != nil || next.Header().StoreID != "destination-a" || next.Header().ParentArtifactDigest != first.ArtifactDigest() || next.Header().Generation != 2 || !bytes.Equal(before, first.Bytes()) {
		t.Fatal("parent lineage", err)
	}
	other, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{StoreID: "destination-b"})
	if err != nil || other.Header().Generation != 1 || other.Header().ParentGeneration != 0 {
		t.Fatal("independent destination", err)
	}
	if c, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{Parent: first, StoreID: "destination-b"}); c != nil || !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("crossed destinations", err)
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("capture replayed native accounting")
	}
}

func TestCheckpointCaptureRealOwners(t *testing.T) {
	h := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	capturedCheckpoint(t, h)
	_ = collabClose(t, h)
	capturedCheckpoint(t, h)
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "capture", "a")
	coordinatorFinishOnCleanup(t, s)
	capturedCheckpoint(t, f.h)
	peerPropose(t, s, "proposal", "b")
	q := collabReceive(t, f.h.CoordinatorRequests())
	capturedCheckpoint(t, f.h)
	f.h.coordinatorDecision(coordinatorDecisionFor(q, "accept", "accept"))
	if !coordinatorResultFor(t, f.h, "accept").Applied {
		t.Fatal("decision rejected")
	}
	capturedCheckpoint(t, f.h)
	finishPeerSession(s)
}
