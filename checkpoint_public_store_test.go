package agents

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func checkpointActualStoreCuts(t *testing.T) (*Checkpoint, *Checkpoint, func()) {
	t.Helper()
	var models atomic.Int32
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{}, func(ch chan<- collaborationToolSession) Backend {
		b := toolSessionBackend(ch)
		return backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			models.Add(1)
			return b.Run(ctx, r, emit)
		})
	})
	s := f.start(t, "stored-work", "a")
	coordinatorFinishOnCleanup(t, s)
	first, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{StoreID: "actual-store"})
	journalError(t, err, nil)
	finishPeerSession(s)
	journalError(t, collabReceive(t, f.h.Outcomes()).Outcome.Err, nil)
	close(f.work)
	collabDone(t, f.h.Done())
	next, err := f.h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{Parent: first})
	journalError(t, err, nil)
	journalError(t, f.h.Close(), nil)
	journalError(t, f.team.Close(), nil)
	check := func() {
		t.Helper()
		journalFailIf(t, models.Load() != 1 || len(f.team.Ledger().Entries()) != 1, "storage repeated native work or accounting")
		for _, c := range []*Checkpoint{first, next} {
			read, err := ReadCheckpoint(bytes.NewReader(c.Bytes()), CheckpointReadLimits{})
			journalError(t, err, nil)
			journalFailIf(t, read.ArtifactDigest() != c.ArtifactDigest(), "post-close read changed identity")
		}
	}
	check()
	return first, next, check
}

// Only the filesystem dependency is replaced. Candidates and every operation
// under test use the public capture, store, receipt and read APIs.
func checkpointPublicFaultStore(t *testing.T, files *checkpointStoreFake) *CheckpointStore {
	t.Helper()
	codec, err := newCheckpointDocumentCodec(checkpointReadLimits{})
	journalError(t, err, nil)
	internal, err := newCheckpointStore(files, codec, checkpointStoreLimits{})
	journalError(t, err, nil)
	s := &CheckpointStore{store: internal}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func checkpointExactReceipt(t *testing.T, r CheckpointDurabilityReceipt, c *Checkpoint, confirmed bool) {
	t.Helper()
	journalFailIf(t, r.Confirmed() != confirmed || r.ArtifactDigest() != c.ArtifactDigest() || !reflect.DeepEqual(r.Header(), c.Header()), "receipt changed candidate identity", r.Header(), c.Header())
}

func TestCheckpointPublicStoreActualPrepublicationFaults(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "create", "write", "file-sync", "file-close", "verify", "cancel"} {
		t.Run(phase, func(t *testing.T) {
			first, next, inert := checkpointActualStoreCuts(t)
			files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
			s := checkpointPublicFaultStore(t, files)
			r, err := s.Commit(context.Background(), first)
			journalError(t, err, nil)
			checkpointExactReceipt(t, r, first, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failed := false
			files.hook = func(op string) error {
				if phase == "cancel" && op == "write" {
					failed = true
					cancel()
				}
				if !failed && op == phase {
					failed = true
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			r, err = s.Commit(ctx, next)
			journalFailIf(t, err == nil || errors.Is(err, ErrCheckpointUnconfirmed) || !failed || r.Confirmed(), "prepublication fault not observed", phase, err)
			state, err := s.Snapshot(context.Background())
			journalError(t, err, nil)
			journalFailIf(t, state.Pending != nil || state.Confirmed.ArtifactDigest() != first.ArtifactDigest() || !bytes.Equal(files.data, first.Bytes()) || files.temp != nil, "prepublication changed confirmed bytes or leaked temp")
			files.hook = nil
			r, err = s.Commit(context.Background(), next)
			journalError(t, err, nil)
			checkpointExactReceipt(t, r, next, true)
			inert()
		})
	}
}

func TestCheckpointPublicStoreActualUncertainPublication(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"rename-before", "rename-after", "directory-sync", "published-cancel", "readback", "final-readback", "published-inode", "published-bytes"} {
		t.Run(phase, func(t *testing.T) {
			first, next, inert := checkpointActualStoreCuts(t)
			files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}, renameAfterError: phase == "rename-after"}
			s := checkpointPublicFaultStore(t, files)
			_, err := s.Commit(context.Background(), first)
			journalError(t, err, nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failed, renamed := false, false
			reads := 0
			files.hook = func(op string) error {
				if op == "rename" {
					renamed = true
					if phase == "published-cancel" {
						failed = true
						cancel()
					}
				}
				if renamed && op == "read" {
					reads++
				}
				if op == "directory-sync" && (phase == "published-inode" || phase == "published-bytes") {
					failed = true
					if phase == "published-inode" {
						files.id.inode++
					} else {
						files.data[0] = '!'
					}
				}
				if !failed && (op == "rename" && (phase == "rename-before" || phase == "rename-after") || op == phase || op == "read" && (phase == "readback" && reads == 1 || phase == "final-readback" && reads == 2)) {
					failed = true
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			r, err := s.Commit(ctx, next)
			journalError(t, err, ErrCheckpointUnconfirmed)
			journalFailIf(t, !failed, "uncertain boundary not reached", phase)
			checkpointExactReceipt(t, r, next, false)
			state, err := s.Snapshot(context.Background())
			journalError(t, err, nil)
			journalFailIf(t, state.Confirmed.ArtifactDigest() != first.ArtifactDigest() || state.Pending.ArtifactDigest() != next.ArtifactDigest(), "pending identity lost")
			r, err = s.Commit(context.Background(), first)
			journalError(t, err, ErrCheckpointUnconfirmed)
			checkpointExactReceipt(t, r, next, false)
			_, err = s.Confirm(context.Background(), first.ArtifactDigest())
			journalError(t, err, ErrCheckpointConflict)
			files.hook = nil
			r, err = s.Confirm(context.Background(), next.ArtifactDigest())
			if phase == "published-bytes" {
				journalError(t, err, ErrCheckpointUnconfirmed)
				checkpointExactReceipt(t, r, next, false)
				files.data = next.Bytes()
				r, err = s.Confirm(context.Background(), next.ArtifactDigest())
			}
			if phase == "rename-before" {
				journalError(t, err, ErrCheckpointUnconfirmed)
				checkpointExactReceipt(t, r, next, false)
				journalFailIf(t, !bytes.Equal(files.data, first.Bytes()), "old visible bytes replaced")
			} else {
				journalError(t, err, nil)
				checkpointExactReceipt(t, r, next, true)
			}
			inert()
		})
	}
}

func TestCheckpointPublicStoreActualReceiptLoss(t *testing.T) {
	t.Parallel()
	first, next, inert := checkpointActualStoreCuts(t)
	files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
	s := checkpointPublicFaultStore(t, files)
	_, err := s.Commit(context.Background(), first)
	journalError(t, err, nil)
	// Publication succeeds; the caller loses the returned receipt and closes.
	_, err = s.Commit(context.Background(), next)
	journalError(t, err, nil)
	journalError(t, s.Close(), nil)
	reopened := checkpointPublicFaultStore(t, &checkpointStoreFake{data: append([]byte(nil), files.data...), id: files.id})
	state, err := reopened.Snapshot(context.Background())
	journalError(t, err, nil)
	journalFailIf(t, state.Confirmed != nil || state.Pending.ArtifactDigest() != next.ArtifactDigest(), "reopen invented durability")
	for range 3 {
		r, err := reopened.Confirm(context.Background(), next.ArtifactDigest())
		journalError(t, err, nil)
		checkpointExactReceipt(t, r, next, true)
		inert()
	}
	journalError(t, reopened.Close(), nil)
	read, err := ReadCheckpoint(bytes.NewReader(state.Pending.Bytes()), CheckpointReadLimits{})
	journalError(t, err, nil)
	journalFailIf(t, read.ArtifactDigest() != next.ArtifactDigest(), "store close invalidated returned artifact")
}

func TestCheckpointPublicStoreActualConfirmationFaults(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "target-sync", "directory-sync", "readback", "replace-inode"} {
		t.Run(phase, func(t *testing.T) {
			first, next, inert := checkpointActualStoreCuts(t)
			files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
			s := checkpointPublicFaultStore(t, files)
			_, err := s.Commit(context.Background(), first)
			journalError(t, err, nil)
			files.hook = func(op string) error {
				if op == "directory-sync" {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			_, err = s.Commit(context.Background(), next)
			journalError(t, err, ErrCheckpointUnconfirmed)
			reads, failed := 0, false
			files.hook = func(op string) error {
				if op == "read" {
					reads++
				}
				if phase == "replace-inode" && op == "directory-sync" {
					failed = true
					files.id.inode++
				}
				if op == phase || phase == "readback" && op == "read" && reads == 2 {
					failed = true
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			r, err := s.Confirm(context.Background(), next.ArtifactDigest())
			journalError(t, err, ErrCheckpointUnconfirmed)
			journalFailIf(t, !failed, "confirmation boundary not reached", phase)
			checkpointExactReceipt(t, r, next, false)
			state, err := s.Snapshot(context.Background())
			journalError(t, err, nil)
			journalFailIf(t, state.Confirmed.ArtifactDigest() != first.ArtifactDigest() || state.Pending.ArtifactDigest() != next.ArtifactDigest(), "failed confirmation changed candidates")
			files.hook = nil
			r, err = s.Confirm(context.Background(), next.ArtifactDigest())
			journalError(t, err, nil)
			checkpointExactReceipt(t, r, next, true)
			inert()
		})
	}
}

func TestCheckpointPublicStoreActualConcurrentClose(t *testing.T) {
	t.Parallel()
	first, _, inert := checkpointActualStoreCuts(t)
	files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
	s := checkpointPublicFaultStore(t, files)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	files.hook = func(op string) error {
		if op == "write" {
			close(entered)
			<-release
		}
		return nil
	}
	committed := make(chan error, 1)
	go func() { _, err := s.Commit(context.Background(), first); committed <- err }()
	collabDone(t, entered)
	_, err := s.Commit(context.Background(), first)
	journalError(t, err, ErrCheckpointBusy)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	collabEventually(t, func() bool { _, e := s.Snapshot(context.Background()); return errors.Is(e, ErrCheckpointClosed) })
	select {
	case err := <-closed:
		t.Fatal("close released active physical owner", err)
	default:
	}
	once.Do(func() { close(release) })
	journalError(t, collabReceive(t, committed), ErrCheckpointClosed)
	journalError(t, collabReceive(t, closed), nil)
	journalFailIf(t, !files.closed || files.temp != nil, "close leaked physical resources")
	inert()
}
