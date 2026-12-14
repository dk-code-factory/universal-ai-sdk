package agents

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"sync"
	"testing"
)

func publicCheckpointFixture(t *testing.T, parent *Checkpoint) *Checkpoint {
	t.Helper()
	d := documentFixture(t, 2)
	d.Content.Policy.Categories = []string{"reports"}
	d.Journal.Options.Content = d.Content
	if parent != nil {
		h := parent.Header()
		d.Identity.CheckpointID = "checkpoint-next"
		d.Identity.Generation = h.Generation + 1
		d.Identity.ParentGeneration = h.Generation
		d.Identity.ParentPayloadDigest = h.PayloadDigest
		d.Identity.ParentArtifactDigest = parent.ArtifactDigest()
	}
	c, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadCheckpoint(bytes.NewReader(c.bytes), CheckpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestCheckpointAPIPendingReceiptAndExactIdentity(t *testing.T) {
	codec := documentCodec(t, checkpointReadLimits{})
	files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
	internal, err := newCheckpointStore(files, codec, checkpointStoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	s := &CheckpointStore{store: internal}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	first := publicCheckpointFixture(t, nil)
	before := first.Bytes()
	r, err := s.Commit(ctx, first)
	if err != nil || !r.Confirmed() || r.ArtifactDigest() != first.ArtifactDigest() || !reflect.DeepEqual(r.Header(), first.Header()) {
		t.Fatal("commit identity", r, err)
	}
	next := publicCheckpointFixture(t, first)
	files.hook = func(op string) error {
		if op == "directory-sync" {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	r, err = s.Commit(ctx, next)
	if !errors.Is(err, ErrCheckpointUnconfirmed) || r.Confirmed() || r.ArtifactDigest() != next.ArtifactDigest() || !reflect.DeepEqual(r.Header(), next.Header()) {
		t.Fatal("uncertain identity", r, err)
	}
	state, err := s.Snapshot(ctx)
	if err != nil || state.Confirmed.ArtifactDigest() != first.ArtifactDigest() || state.Pending.ArtifactDigest() != next.ArtifactDigest() {
		t.Fatal("pending/confirmed distinction", state, err)
	}
	state.Pending.Bytes()[0] = '!'
	state.Pending.Payload()[0] = '!'
	h := state.Pending.Header()
	h.RequiredFeatures[0], h.Content.Categories[0] = "changed", "changed"
	h = r.Header()
	h.RequiredFeatures[0], h.Content.Categories[0] = "changed", "changed"
	if _, err := s.Confirm(ctx, first.ArtifactDigest()); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("confirmed wrong artifact", err)
	}
	if got, err := s.Commit(ctx, first); !errors.Is(err, ErrCheckpointUnconfirmed) || got.ArtifactDigest() != next.ArtifactDigest() {
		t.Fatal("pending candidate overwritten", got, err)
	}
	files.hook = nil
	r, err = s.Confirm(ctx, next.ArtifactDigest())
	if err != nil || !r.Confirmed() || !reflect.DeepEqual(r.Header(), next.Header()) || !bytes.Equal(before, first.Bytes()) {
		t.Fatal("confirmation changed lineage or immutable handles", r, err)
	}
	state, err = s.Snapshot(ctx)
	if err != nil || state.Pending != nil || !bytes.Equal(state.Confirmed.Bytes(), next.Bytes()) {
		t.Fatal("confirmed snapshot", state, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(state.Confirmed.Bytes(), next.Bytes()) || r.ArtifactDigest() != next.ArtifactDigest() {
		t.Fatal("close invalidated returned data")
	}
	if _, err := s.Snapshot(ctx); !errors.Is(err, ErrCheckpointClosed) {
		t.Fatal("closed store accepted operation", err)
	}
}

func TestCheckpointAPIImmutableConcurrentViews(t *testing.T) {
	c := publicCheckpointFixture(t, nil)
	want := c.Bytes()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 16; j++ {
				c.Bytes()[0], c.Payload()[0] = '!', '!'
				h := c.Header()
				h.RequiredFeatures[0], h.Content.Categories[0] = "changed", "changed"
			}
		}()
	}
	wg.Wait()
	if !bytes.Equal(c.Bytes(), want) || c.Header().RequiredFeatures[0] == "changed" || c.Header().Content.Categories[0] != "reports" {
		t.Fatal("data views alias immutable candidate")
	}
}

type checkpointAPIHostileError struct{ calls int }

func (e *checkpointAPIHostileError) Error() string { e.calls++; return "private diagnostic" }
func (e *checkpointAPIHostileError) Is(error) bool { e.calls++; return false }
func (e *checkpointAPIHostileError) Unwrap() error { e.calls++; return nil }

type checkpointAPIErrorReader struct{ err error }

func (r checkpointAPIErrorReader) Read([]byte) (int, error) { return 0, r.err }

func TestCheckpointAPIInputBoundsAndSafeFailures(t *testing.T) {
	c := publicCheckpointFixture(t, nil)
	for _, tt := range []struct {
		limits CheckpointReadLimits
		kind   error
	}{
		{CheckpointReadLimits{MaxBytes: int64(len(c.Bytes()) - 1), MaxStringBytes: 1024}, ErrCheckpointLimit},
		{CheckpointReadLimits{MaxRecords: 1}, ErrCheckpointInvalid},
		{CheckpointReadLimits{MaxValidationBytes: 1}, ErrCheckpointLimit},
	} {
		if got, err := ReadCheckpoint(bytes.NewReader(c.Bytes()), tt.limits); got != nil || !errors.Is(err, tt.kind) {
			t.Fatal("reader ceiling bypassed", tt.limits, err)
		}
	}
	for _, data := range [][]byte{c.Bytes()[:20], append(c.Bytes(), []byte("{}")...), []byte(`{"private":"diagnostic"}`)} {
		if got, err := ReadCheckpoint(bytes.NewReader(data), CheckpointReadLimits{}); got != nil || err == nil {
			t.Fatal("invalid artifact accepted")
		}
	}
	// A foundation test schema cannot become a public partial-owner escape hatch.
	if _, err := ReadCheckpoint(bytes.NewReader(checkpointTestCandidate(t).bytes), CheckpointReadLimits{}); !errors.Is(err, ErrCheckpointUnsupported) {
		t.Fatal("public read bypassed production owner schema", err)
	}
	hostile := &checkpointAPIHostileError{}
	_, err := ReadCheckpoint(checkpointAPIErrorReader{hostile}, CheckpointReadLimits{})
	var safe *CheckpointError
	if !errors.Is(err, ErrCheckpointIO) || !errors.As(err, &safe) || safe.Kind() != ErrCheckpointIO || safe.Operation() == "" || hostile.calls != 0 {
		t.Fatal("unsafe failure boundary")
	}
	if _, err = ReadCheckpoint(nil, CheckpointReadLimits{}); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal("nil source", err)
	}
	var zero Checkpoint
	var absent *Checkpoint
	for _, value := range []*Checkpoint{&zero, absent} {
		if value.ArtifactDigest() != "" || value.Bytes() != nil || value.Payload() != nil || value.Header().Generation != 0 {
			t.Fatal("invalid handle exposed data")
		}
	}
	var store CheckpointStore
	ctx := context.Background()
	if _, err := store.Commit(ctx, c); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	if _, err := store.Confirm(ctx, ""); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	if _, err := store.Snapshot(ctx); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	if err := store.Close(); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	if (CheckpointDurabilityReceipt{}).Confirmed() {
		t.Fatal("zero receipt confirmed durability")
	}
}
