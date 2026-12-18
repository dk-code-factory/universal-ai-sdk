package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"
)

type checkpointStoreFake struct {
	data             []byte
	id               checkpointFileIdentity
	temp             *checkpointStoreFakeTemp
	hook             func(string) error
	events           []string
	partial          int
	renameAfterError bool
	closed           bool
}

func (f *checkpointStoreFake) step(name string) error {
	f.events = append(f.events, name)
	if f.hook != nil {
		return f.hook(name)
	}
	return nil
}
func (f *checkpointStoreFake) readTarget(max int64) ([]byte, bool, checkpointFileIdentity, error) {
	if err := f.step("read"); err != nil {
		return nil, false, f.id, err
	}
	if int64(len(f.data)) > max {
		return nil, true, f.id, errCheckpointLimit
	}
	return append([]byte(nil), f.data...), f.data != nil, f.id, nil
}
func (f *checkpointStoreFake) createTemp() (checkpointTemporary, error) {
	if err := f.step("create"); err != nil {
		return nil, err
	}
	if f.temp != nil {
		return nil, errCheckpointBusy
	}
	f.temp = &checkpointStoreFakeTemp{owner: f}
	return f.temp, nil
}
func (f *checkpointStoreFake) verifyTarget(exists bool, id checkpointFileIdentity) error {
	if err := f.step("verify"); err != nil {
		return err
	}
	if exists != (f.data != nil) || exists && id != f.id {
		return errCheckpointConflict
	}
	return nil
}
func (f *checkpointStoreFake) rename(string) error {
	err := f.step("rename")
	if err != nil && !f.renameAfterError {
		return err
	}
	f.data = append([]byte(nil), f.temp.b.Bytes()...)
	f.id.inode++
	f.temp = nil
	return err
}
func (f *checkpointStoreFake) syncTarget(id checkpointFileIdentity) error {
	if id != f.id {
		return errCheckpointConflict
	}
	return f.step("target-sync")
}
func (f *checkpointStoreFake) syncDirectory() error { return f.step("directory-sync") }
func (f *checkpointStoreFake) removeTemp(string) error {
	if err := f.step("remove"); err != nil {
		return err
	}
	if f.temp == nil {
		return errCheckpointInvalid
	}
	f.temp = nil
	return nil
}
func (f *checkpointStoreFake) checkIdentity() error { return f.step("identity") }
func (f *checkpointStoreFake) close() error         { f.closed = true; return f.step("close") }

type checkpointStoreFakeTemp struct {
	owner  *checkpointStoreFake
	b      bytes.Buffer
	closed bool
}

func (t *checkpointStoreFakeTemp) name() string { return "owned" }
func (t *checkpointStoreFakeTemp) Write(b []byte) (int, error) {
	if err := t.owner.step("write"); err != nil {
		return 0, err
	}
	if t.owner.partial > 0 && len(b) > t.owner.partial {
		b = b[:t.owner.partial]
	}
	return t.b.Write(b)
}
func (t *checkpointStoreFakeTemp) Sync() error  { return t.owner.step("file-sync") }
func (t *checkpointStoreFakeTemp) Close() error { t.closed = true; return t.owner.step("file-close") }

func checkpointStoreFixture(t *testing.T, limits checkpointStoreLimits) (*checkpointStore, *checkpointStoreFake, *checkpointCandidate) {
	t.Helper()
	f := &checkpointStoreFake{}
	s, err := newCheckpointStore(f, checkpointTestCodec(t, checkpointReadLimits{}), limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.close() })
	return s, f, checkpointTestCandidate(t)
}
func checkpointStoreNext(t *testing.T, c *checkpointCandidate) *checkpointCandidate {
	t.Helper()
	h := copyCheckpointHeader(c.envelope.Header)
	h.ParentGeneration = h.Generation
	h.Generation++
	h.ParentPayloadDigest = h.PayloadDigest
	h.ParentArtifactDigest = c.artifactDigest
	h.Position.Revision++
	h.Position.JournalSequence++
	h.Position.PhysicalVersion++
	var p checkpointTestPayload
	if err := json.Unmarshal(c.envelope.Payload, &p); err != nil {
		t.Fatal(err)
	}
	p.Position = h.Position
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	next, err := checkpointTestCodec(t, checkpointReadLimits{}).encode(h, b)
	if err != nil {
		t.Fatal(err)
	}
	return next
}
func checkpointStoreWait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("owned operation did not settle")
		var zero T
		return zero
	}
}

func TestCheckpointStoreCommitCASAndImmutableReceipts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
	f.partial = 37
	r, err := s.commit(ctx, c)
	if err != nil || !r.Confirmed || r.ArtifactDigest != c.artifactDigest || !bytes.Equal(f.data, c.bytes) {
		t.Fatal(r, err)
	}
	// Every chunk completed before file synchronization and rename; publication
	// needs both synchronization boundaries before the confirmed receipt.
	positions := map[string]int{}
	for i, e := range f.events {
		positions[e] = i
	}
	if !(positions["write"] < positions["file-sync"] && positions["file-sync"] < positions["file-close"] && positions["file-close"] < positions["rename"] && positions["rename"] < positions["directory-sync"]) {
		t.Fatal(f.events)
	}
	r.Header.RequiredFeatures[0] = "mutated"
	current, pending, err := s.snapshot(ctx)
	if err != nil || pending != nil || current.envelope.Header.RequiredFeatures[0] != "fixture_records" {
		t.Fatal(err)
	}
	current.bytes[0] = '!'
	current.envelope.Payload[0] = '!'
	if r, err = s.commit(ctx, c); err != nil || !r.Confirmed {
		t.Fatal("idempotent confirmed receipt", err)
	}
	next := checkpointStoreNext(t, c)
	if r, err = s.commit(ctx, next); err != nil || !r.Confirmed {
		t.Fatal(r, err)
	}
	if _, err = s.commit(ctx, c); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("stale parent accepted", err)
	}
	// Equal content with a different target inode is still an ownership conflict.
	f.id.inode++
	if _, err = s.commit(ctx, checkpointStoreNext(t, next)); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("replacement target accepted", err)
	}
}

func TestCheckpointStorePrepublicationFailuresPreserveConfirmed(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "create", "write", "file-sync", "file-close", "verify"} {
		t.Run(phase, func(t *testing.T) {
			s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
			ctx := context.Background()
			if _, err := s.commit(ctx, c); err != nil {
				t.Fatal(err)
			}
			next := checkpointStoreNext(t, c)
			failed := false
			f.hook = func(op string) error {
				if op == phase && !failed {
					failed = true
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			if _, err := s.commit(ctx, next); err == nil || !failed {
				t.Fatal("fault not observed", err)
			}
			current, pending, err := s.snapshot(ctx)
			if err != nil || pending != nil || current.artifactDigest != c.artifactDigest || !bytes.Equal(f.data, c.bytes) {
				t.Fatal("prepublication state changed", err)
			}
			f.hook = nil
			if r, err := s.commit(ctx, next); err != nil || !r.Confirmed {
				t.Fatal("retry", r, err)
			}
		})
	}
}

func TestCheckpointStoreUncertainPublicationExactConfirmation(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"rename", "directory-sync", "published-cancel", "readback"} {
		t.Run(phase, func(t *testing.T) {
			s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
			ctx := context.Background()
			if _, err := s.commit(ctx, c); err != nil {
				t.Fatal(err)
			}
			next := checkpointStoreNext(t, c)
			opctx, cancel := context.WithCancel(ctx)
			defer cancel()
			failed := false
			renamed := false
			f.renameAfterError = true
			f.hook = func(op string) error {
				if op == "rename" {
					renamed = true
					if phase == "published-cancel" {
						failed = true
						cancel()
					}
				}
				if !failed && (op == phase || phase == "readback" && op == "read" && renamed) {
					failed = true
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			r, err := s.commit(opctx, next)
			if !failed || !errors.Is(err, errCheckpointUnconfirmed) || r.Confirmed || r.ArtifactDigest != next.artifactDigest {
				t.Fatal(r, err)
			}
			old, pending, err := s.snapshot(ctx)
			if err != nil || old.artifactDigest != c.artifactDigest || pending.artifactDigest != next.artifactDigest {
				t.Fatal("pending identity", err)
			}
			if _, err = s.commit(ctx, checkpointStoreNext(t, next)); !errors.Is(err, errCheckpointUnconfirmed) {
				t.Fatal("pending overwritten", err)
			}
			if _, err = s.confirm(ctx, c.artifactDigest); !errors.Is(err, errCheckpointConflict) {
				t.Fatal("wrong confirmation accepted", err)
			}
			f.hook = nil
			if r, err = s.confirm(ctx, next.artifactDigest); err != nil || !r.Confirmed {
				t.Fatal(r, err)
			}
			if _, err = s.commit(ctx, checkpointStoreNext(t, next)); err != nil {
				t.Fatal("confirmed lineage unavailable", err)
			}
		})
	}
}

func TestCheckpointStoreRenameFailureCannotConfirmOldBytes(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"absent", "old-visible"} {
		t.Run(state, func(t *testing.T) {
			s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
			ctx := context.Background()
			candidate := c
			if state == "old-visible" {
				if _, err := s.commit(ctx, c); err != nil {
					t.Fatal(err)
				}
				candidate = checkpointStoreNext(t, c)
			}
			previousBytes := append([]byte(nil), f.data...)
			f.hook = func(op string) error {
				if op == "rename" {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			if _, err := s.commit(ctx, candidate); !errors.Is(err, errCheckpointUnconfirmed) {
				t.Fatal(err)
			}
			f.hook = nil
			if receipt, err := s.confirm(ctx, candidate.artifactDigest); !errors.Is(err, errCheckpointUnconfirmed) || receipt.Confirmed {
				t.Fatal("different visible bytes confirmed", receipt, err)
			}
			confirmed, pending, err := s.snapshot(ctx)
			if err != nil || pending == nil || pending.artifactDigest != candidate.artifactDigest || !bytes.Equal(f.data, previousBytes) {
				t.Fatal("uncertain candidate or previous bytes changed", err)
			}
			if state == "old-visible" && (confirmed == nil || confirmed.artifactDigest != c.artifactDigest) || state == "absent" && confirmed != nil {
				t.Fatal("previous confirmation changed")
			}
			if err := s.close(); err != nil || !f.closed || f.temp != nil {
				t.Fatal("owned unpublished temp leaked", err)
			}
		})
	}
}

func TestCheckpointStoreConfirmationFailuresRemainPending(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "target-sync", "directory-sync", "readback", "replace-inode"} {
		t.Run(phase, func(t *testing.T) {
			s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
			ctx := context.Background()
			f.data = append([]byte(nil), c.bytes...)
			s.pending = copyCheckpointCandidate(c)
			s.exists = true
			reads := 0
			f.hook = func(op string) error {
				if op == "read" {
					reads++
				}
				if op == phase || phase == "readback" && op == "read" && reads == 2 {
					return io.ErrUnexpectedEOF
				}
				if phase == "replace-inode" && op == "directory-sync" {
					f.id.inode++
				}
				return nil
			}
			if r, err := s.confirm(ctx, c.artifactDigest); !errors.Is(err, errCheckpointUnconfirmed) || r.Confirmed {
				t.Fatal(r, err)
			}
			if s.pending == nil || s.confirmed != nil {
				t.Fatal("failure promoted durability")
			}
			f.hook = nil
			if r, err := s.confirm(ctx, c.artifactDigest); err != nil || !r.Confirmed {
				t.Fatal(r, err)
			}
		})
	}
}

func TestCheckpointStoreReopenIsUnconfirmedAndStrict(t *testing.T) {
	t.Parallel()
	c := checkpointTestCandidate(t)
	ctx := context.Background()
	for _, corrupt := range []bool{false, true} {
		f := &checkpointStoreFake{data: append([]byte(nil), c.bytes...)}
		if corrupt {
			f.data[len(f.data)/2] ^= 1
		}
		s, err := newCheckpointStore(f, checkpointTestCodec(t, checkpointReadLimits{}), checkpointStoreLimits{})
		if corrupt {
			if err == nil || !f.closed {
				t.Fatal("corruption accepted or ownership leaked", err)
			}
			continue
		}
		func() {
			defer s.close()
			old, pending, err := s.snapshot(ctx)
			if err != nil || old != nil || pending.artifactDigest != c.artifactDigest {
				t.Fatal("reopen certified durability", err)
			}
			if r, err := s.confirm(ctx, c.artifactDigest); err != nil || !r.Confirmed {
				t.Fatal(r, err)
			}
		}()
	}
}

func TestCheckpointStoreBoundsAndCancellation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{MaxOperations: 2, MaxTotalBytes: 1})
	if _, err := s.commit(ctx, c); !errors.Is(err, errCheckpointLimit) || len(f.events) != 1 {
		t.Fatal("oversize performed storage work", err, f.events)
	}
	if _, _, err := s.snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.snapshot(ctx); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("operation limit replenished", err)
	}
	s2, f2, c2 := checkpointStoreFixture(t, checkpointStoreLimits{MaxTotalBytes: uint64(len(c.bytes))})
	f2.hook = func(op string) error {
		if op == "write" {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	if _, err := s2.commit(ctx, c2); err == nil {
		t.Fatal("write fault missed")
	}
	f2.hook = nil
	if _, err := s2.commit(ctx, c2); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("failed write replenished bytes", err)
	}
	s3, f3, c3 := checkpointStoreFixture(t, checkpointStoreLimits{})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s3.commit(canceled, c3); !errors.Is(err, context.Canceled) || len(f3.events) != 1 {
		t.Fatal("canceled work admitted", err)
	}
	if _, err := s3.commit(nil, c3); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
}

func TestCheckpointStoreCloseJoinsPhysicalOwnerAndRejectsBusy(t *testing.T) {
	t.Parallel()
	s, f, c := checkpointStoreFixture(t, checkpointStoreLimits{})
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	f.hook = func(op string) error {
		if op == "write" {
			close(entered)
			<-release
		}
		return nil
	}
	committed := make(chan error, 1)
	go func() { _, err := s.commit(context.Background(), c); committed <- err }()
	checkpointStoreWait(t, entered)
	if _, err := s.commit(context.Background(), c); !errors.Is(err, errCheckpointBusy) {
		t.Fatal("unbounded admission", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- s.close() }()
	checkpointStoreWait(t, s.closing)
	select {
	case err := <-closed:
		t.Fatal("close released active owner", err)
	default:
	}
	if _, err := s.commit(context.Background(), c); !errors.Is(err, errCheckpointClosed) {
		t.Fatal(err)
	}
	close(release)
	if err := checkpointStoreWait(t, committed); !errors.Is(err, errCheckpointClosed) {
		t.Fatal("active owner ignored shutdown", err)
	}
	if err := checkpointStoreWait(t, closed); err != nil || !f.closed || f.temp != nil {
		t.Fatal("close did not clean owner", err)
	}
	if err := s.close(); err != nil {
		t.Fatal("repeat close", err)
	}
}
