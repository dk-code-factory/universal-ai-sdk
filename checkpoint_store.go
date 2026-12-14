package agents

import (
	"bytes"
	"context"
	"sync"
)

type checkpointStoreLimits struct {
	MaxOperations uint64
	MaxTotalBytes uint64
}

func (l checkpointStoreLimits) normalized() (checkpointStoreLimits, error) {
	if l.MaxOperations == 0 {
		l.MaxOperations = 65536
	}
	if l.MaxTotalBytes == 0 {
		l.MaxTotalBytes = 1 << 30
	}
	if l.MaxOperations > 1<<30 || l.MaxTotalBytes > 1<<40 {
		return l, checkpointFailure(errCheckpointInvalid, "store_limits", nil)
	}
	return l, nil
}

type checkpointDurabilityReceipt struct {
	Header         checkpointHeader
	ArtifactDigest string
	Confirmed      bool
}

// A store owns one physical operation at a time, without a request queue or
// background goroutine. Busy callers retain their requests. Reopened bytes are
// visible but unconfirmed until explicitly synchronized through confirm.
type checkpointStore struct {
	files                  checkpointFileOperations
	codec                  *checkpointCodec
	limits                 checkpointStoreLimits
	gate                   chan struct{}
	closing                chan struct{}
	done                   chan struct{}
	once                   sync.Once
	closeErr               error
	operations, totalBytes uint64
	confirmed, pending     *checkpointCandidate
	targetID               checkpointFileIdentity
	exists                 bool
	cleanupName            string
}

// Ownership of files transfers on entry, including on construction failure.
// codec is code-owned and immutable; no payload can select its implementation.
func newCheckpointStore(files checkpointFileOperations, codec *checkpointCodec, limits checkpointStoreLimits) (_ *checkpointStore, err error) {
	if files == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "store_files", nil)
	}
	defer func() {
		if err != nil {
			_ = files.close()
		}
	}()
	if codec == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "store_codec", nil)
	}
	l, err := limits.normalized()
	if err != nil {
		return nil, err
	}
	s := &checkpointStore{files: files, codec: codec, limits: l, gate: make(chan struct{}, 1), closing: make(chan struct{}), done: make(chan struct{})}
	b, exists, id, err := files.readTarget(codec.limits.MaxBytes)
	if err != nil {
		return nil, checkpointBoundaryFailure(err, errCheckpointIO, "store_open")
	}
	s.exists, s.targetID = exists, id
	if exists {
		s.pending, err = codec.decode(bytes.NewReader(b))
		if err != nil {
			return nil, err
		}
	}
	s.gate <- struct{}{}
	return s, nil
}

func (s *checkpointStore) admit(ctx context.Context) error {
	if ctx == nil {
		return checkpointFailure(errCheckpointInvalid, "store_context", nil)
	}
	select {
	case <-s.closing:
		return checkpointFailure(errCheckpointClosed, "store_admission", nil)
	default:
	}
	select {
	case <-ctx.Done():
		return checkpointFailure(errCheckpointIO, "store_canceled", ctx.Err())
	case <-s.gate:
		if err := s.interrupted(ctx); err != nil {
			s.release()
			return err
		}
		if s.operations >= s.limits.MaxOperations {
			s.release()
			return checkpointFailure(errCheckpointLimit, "store_operations", nil)
		}
		s.operations++
		return nil
	default:
		return checkpointFailure(errCheckpointBusy, "store_admission", nil)
	}
}
func (s *checkpointStore) release() { s.gate <- struct{}{} }
func (s *checkpointStore) interrupted(ctx context.Context) error {
	select {
	case <-s.closing:
		return checkpointFailure(errCheckpointClosed, "store_operation", nil)
	default:
	}
	if err := ctx.Err(); err != nil {
		return checkpointFailure(errCheckpointIO, "store_canceled", err)
	}
	return nil
}
func checkpointReceipt(c *checkpointCandidate, confirmed bool) checkpointDurabilityReceipt {
	if c == nil {
		return checkpointDurabilityReceipt{}
	}
	return checkpointDurabilityReceipt{Header: copyCheckpointHeader(c.envelope.Header), ArtifactDigest: c.artifactDigest, Confirmed: confirmed}
}
func copyCheckpointCandidate(c *checkpointCandidate) *checkpointCandidate {
	if c == nil {
		return nil
	}
	return &checkpointCandidate{envelope: checkpointEnvelope{Header: copyCheckpointHeader(c.envelope.Header), Payload: append([]byte(nil), c.envelope.Payload...), Integrity: c.envelope.Integrity}, bytes: append([]byte(nil), c.bytes...), artifactDigest: c.artifactDigest}
}

func (s *checkpointStore) snapshot(ctx context.Context) (confirmed, pending *checkpointCandidate, err error) {
	if err = s.admit(ctx); err != nil {
		return nil, nil, err
	}
	defer s.release()
	return copyCheckpointCandidate(s.confirmed), copyCheckpointCandidate(s.pending), nil
}

func checkpointParentMatches(parent, candidate *checkpointCandidate) bool {
	h := candidate.envelope.Header
	if parent == nil {
		return h.ParentGeneration == 0
	}
	p := parent.envelope.Header
	return h.StoreID == p.StoreID && h.CollaborationID == p.CollaborationID && h.ParentGeneration == p.Generation && h.ParentPayloadDigest == p.PayloadDigest && h.ParentArtifactDigest == parent.artifactDigest && p.Position.precedes(h.Position)
}

func (s *checkpointStore) commit(ctx context.Context, candidate *checkpointCandidate) (checkpointDurabilityReceipt, error) {
	if err := s.admit(ctx); err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	defer s.release()
	if candidate == nil || uint64(len(candidate.bytes)) > s.limits.MaxTotalBytes-s.totalBytes {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointLimit, "store_candidate_bytes", nil)
	}
	// Charge accepted validation/write attempts, including failures, so repeated
	// invalid requests cannot replenish the lifetime validation allowance.
	s.totalBytes += uint64(len(candidate.bytes))
	c, err := s.codec.decode(bytes.NewReader(candidate.bytes))
	if err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	if s.pending != nil {
		return checkpointReceipt(s.pending, false), checkpointFailure(errCheckpointUnconfirmed, "pending_candidate", nil)
	}
	if s.confirmed != nil && c.artifactDigest == s.confirmed.artifactDigest {
		return checkpointReceipt(s.confirmed, true), nil
	}
	if !checkpointParentMatches(s.confirmed, c) {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointConflict, "candidate_parent", nil)
	}
	b, exists, id, err := s.files.readTarget(s.codec.limits.MaxBytes)
	if err != nil {
		return checkpointDurabilityReceipt{}, checkpointBoundaryFailure(err, errCheckpointIO, "commit_read")
	}
	if exists != s.exists || exists && (id != s.targetID || s.confirmed == nil || !bytes.Equal(b, s.confirmed.bytes)) {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointConflict, "commit_target", nil)
	}
	if err = s.interrupted(ctx); err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	temp, err := s.files.createTemp()
	if err != nil {
		return checkpointDurabilityReceipt{}, checkpointBoundaryFailure(err, errCheckpointIO, "commit_temporary")
	}
	name := temp.name()
	s.cleanupName = name
	published := false
	defer func() {
		if !published {
			_ = temp.Close()
			if s.files.removeTemp(name) == nil {
				s.cleanupName = ""
			}
		}
	}()
	if err = checkpointWriteAll(temp, c.bytes); err != nil {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointIO, "commit_write", err)
	}
	if err = s.interrupted(ctx); err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	if err = temp.Sync(); err != nil {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointIO, "commit_file_sync", err)
	}
	if err = temp.Close(); err != nil {
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointIO, "commit_file_close", err)
	}
	if err = s.files.verifyTarget(exists, id); err != nil {
		return checkpointDurabilityReceipt{}, checkpointBoundaryFailure(err, errCheckpointConflict, "commit_target_identity")
	}
	if err = s.interrupted(ctx); err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	// A rename attempt can have taken effect despite an error response. Retain
	// this exact candidate until explicit confirmation; never retry publication.
	s.pending = c
	published = true
	if err = s.files.rename(name); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "commit_rename", err)
	}
	s.cleanupName = ""
	if err = s.interrupted(ctx); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "commit_published", ctx.Err())
	}
	_, present, publishedID, readErr := s.files.readTarget(s.codec.limits.MaxBytes)
	if readErr != nil || !present {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "commit_readback", nil)
	}
	if err = s.files.syncDirectory(); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "commit_directory_sync", err)
	}
	return s.finishConfirmation(c, publishedID)
}

// Confirmation accepts only the exact pending identity and verifies its bytes,
// synchronizes the visible file and directory, then checks identity again.
func (s *checkpointStore) confirm(ctx context.Context, digest string) (checkpointDurabilityReceipt, error) {
	if err := s.admit(ctx); err != nil {
		return checkpointDurabilityReceipt{}, err
	}
	defer s.release()
	if s.pending == nil {
		if s.confirmed != nil && digest == s.confirmed.artifactDigest {
			return checkpointReceipt(s.confirmed, true), nil
		}
		return checkpointDurabilityReceipt{}, checkpointFailure(errCheckpointConflict, "confirmation_identity", nil)
	}
	c := s.pending
	if digest != c.artifactDigest {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointConflict, "confirmation_identity", nil)
	}
	b, exists, id, err := s.files.readTarget(s.codec.limits.MaxBytes)
	if err != nil || !exists || !bytes.Equal(b, c.bytes) {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_target", nil)
	}
	if err = s.interrupted(ctx); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_canceled", ctx.Err())
	}
	if err = s.files.syncTarget(id); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_file_sync", err)
	}
	if err = s.interrupted(ctx); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_canceled", ctx.Err())
	}
	if err = s.files.syncDirectory(); err != nil {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_directory_sync", err)
	}
	return s.finishConfirmation(c, id)
}
func (s *checkpointStore) finishConfirmation(c *checkpointCandidate, expected checkpointFileIdentity) (checkpointDurabilityReceipt, error) {
	b, exists, id, err := s.files.readTarget(s.codec.limits.MaxBytes)
	if err != nil || !exists || id != expected || !bytes.Equal(b, c.bytes) {
		return checkpointReceipt(c, false), checkpointFailure(errCheckpointUnconfirmed, "confirmation_readback", nil)
	}
	s.confirmed, s.pending, s.exists, s.targetID = c, nil, true, id
	s.cleanupName = ""
	return checkpointReceipt(c, true), nil
}

// close stops admission and joins the active physical operation before releasing
// descriptors and writer exclusion. It does not claim to cancel an OS syscall.
func (s *checkpointStore) close() error {
	s.once.Do(func() {
		close(s.closing)
		<-s.gate
		if s.cleanupName != "" {
			s.closeErr = checkpointBoundaryFailureOrNil(s.files.removeTemp(s.cleanupName))
		}
		if err := s.files.close(); s.closeErr == nil {
			s.closeErr = checkpointBoundaryFailureOrNil(err)
		}
		close(s.done)
	})
	<-s.done
	return s.closeErr
}
func checkpointBoundaryFailureOrNil(err error) error {
	if err == nil {
		return nil
	}
	return checkpointBoundaryFailure(err, errCheckpointIO, "store_close")
}
