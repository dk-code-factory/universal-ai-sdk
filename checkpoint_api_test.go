package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

func TestCheckpointAPIActualJournalContentBoundaries(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"batch", "approved", "depth", "content-off"} {
		t.Run(kind, func(t *testing.T) {
			o := checkpointJournalOptions{MaxEntries: 2, MaxBytes: 1 << 20, MaxHistory: 8, MaxPhysical: 1, MaxReservations: 1, MaxRecordBytes: 512 << 10, MaxRecordHistory: 2, MaxValidationBytes: 1 << 24}
			if kind == "approved" {
				o.Content.Policy.Categories = []string{"work_messages"}
				o.Content.WorkMessages = checkpointContentBounds{MaxBytes: 128 << 10, MaxDepth: 64, MaxFields: 256}
			}
			if kind == "depth" {
				o.Content.Policy.Categories = []string{"reports"}
				o.Content.Reports = checkpointContentBounds{MaxBytes: 128 << 10, MaxDepth: 64, MaxFields: 256}
			}
			j, err := newCheckpointJournal("origin-a", o)
			if err != nil {
				t.Fatal(err)
			}
			genesis, lifecycle := checkpointFixture("genesis"), checkpointFixture("lifecycle")
			row := checkpointFixture("work")
			secret := strings.Repeat("private-content-", 5<<10)
			row.Work.Goal, err = checkpointProjectText(j.snapshot.Options.Content, "work_messages", secret, nil, true, true)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "batch" {
				row = checkpointFixture("participant")
			}
			if kind == "depth" {
				row = checkpointFixture("profile")
				text := ""
				row.Profile.Value = checkpointContentValue{Category: "reports", State: "included", Text: &text, Structured: json.RawMessage(strings.Repeat("[", 64) + "0" + strings.Repeat("]", 64))}
			}
			rows := []checkpointStateRecord{genesis, lifecycle, row}
			id, err := j.reserve("genesis", checkpointJournalBudget{Entries: 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: o.MaxBytes - 1, History: uint64(len(rows))})
			if err != nil {
				t.Fatal(err)
			}
			if err := j.accept(id); err != nil {
				t.Fatal(err)
			}
			changes := make([]checkpointJournalChange, len(rows))
			for i := range rows {
				changes[i].After = &rows[i]
			}
			r := journalRecord(j, "atomic-roots", changes...)
			r.Terminal = true
			journalAppend(t, j, id, r)
			snapshot, cut := journalRead(t, j)
			d := documentFixture(t, 2)
			d.Content, d.Journal, d.Records, d.Position = snapshot.Options.Content, snapshot, cut, snapshot.Position
			limits := CheckpointReadLimits{MaxStringBytes: 128 << 10, MaxDepth: 256}
			candidate, err := documentCodec(t, checkpointReadLimits(limits)).encode(documentHeader(d), documentJSON(t, d))
			if err != nil {
				t.Fatal(err)
			}
			got, err := ReadCheckpoint(bytes.NewReader(candidate.bytes), limits)
			if err != nil || !bytes.Equal(got.Bytes(), candidate.bytes) || got.Header().Records != 4 {
				t.Fatal("public read rejected real atomic journal", err)
			}
			if bytes.Contains(got.Bytes(), []byte(secret)) != (kind == "approved") {
				t.Fatal("public view changed content policy")
			}
			if kind == "approved" || kind == "depth" {
				if _, err := ReadCheckpoint(bytes.NewReader(candidate.bytes), CheckpointReadLimits{}); err == nil {
					t.Fatal("artifact raised public reader ceilings")
				}
			}
		})
	}
}
