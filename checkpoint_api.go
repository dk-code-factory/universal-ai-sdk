package agents

import (
	"context"
	"encoding/json"
	"io"
)

// Checkpoint errors expose fixed categories and safe operation labels. Storage
// paths, native diagnostics and arbitrary underlying error methods are excluded.
var (
	ErrCheckpointInvalid     = errCheckpointInvalid
	ErrCheckpointCorrupt     = errCheckpointCorrupt
	ErrCheckpointUnsupported = errCheckpointUnsupported
	ErrCheckpointConflict    = errCheckpointConflict
	ErrCheckpointBusy        = errCheckpointBusy
	ErrCheckpointUnconfirmed = errCheckpointUnconfirmed
	ErrCheckpointClosed      = errCheckpointClosed
	ErrCheckpointIO          = errCheckpointIO
	ErrCheckpointLimit       = errCheckpointLimit
)

// CheckpointError supports errors.As, Kind, Operation and errors.Is. Only known
// cancellation causes are retained; Error never includes artifact or path data.
type CheckpointError = checkpointError

// CheckpointReadLimits are caller-owned ceilings, independent of limits in the
// artifact. Zero fields select finite defaults: 16 MiB, 64 KiB strings, depth 32,
// 1<<20 values, 65536 records, 64 features and 1 GiB cumulative validation bytes.
type CheckpointReadLimits struct {
	MaxBytes           int64
	MaxStringBytes     int
	MaxDepth           int
	MaxValues          uint64
	MaxRecords         uint64
	MaxFeatures        int
	MaxValidationBytes uint64
}

// CheckpointPosition identifies the logical, journal and physical cut. It is
// descriptive data and cannot authorize continuation or recreate live owners.
type CheckpointPosition struct {
	Revision        uint64 `json:"revision"`
	JournalSequence uint64 `json:"journalSequence"`
	PhysicalVersion uint64 `json:"physicalVersion"`
}

// CheckpointContentPolicy describes content explicitly included in an artifact.
// It cannot install policy callbacks or grant access to a live collaboration.
type CheckpointContentPolicy struct {
	Categories   []string `json:"categories"`
	MetadataKeys []string `json:"metadataKeys"`
}

// CheckpointHeader is an independent descriptive copy of the validated header.
// Digests identify exact retained bytes, without claiming authenticity or runtime
// owner coverage. Reading a header never confirms filesystem durability.
type CheckpointHeader struct {
	Magic                string                  `json:"magic"`
	Major                uint64                  `json:"major"`
	Minor                uint64                  `json:"minor"`
	MinimumReader        uint64                  `json:"minimumReader"`
	Profile              string                  `json:"profile"`
	RequiredFeatures     []string                `json:"requiredFeatures"`
	CheckpointID         string                  `json:"checkpointId"`
	StoreID              string                  `json:"storeId"`
	CollaborationID      string                  `json:"collaborationId"`
	Position             CheckpointPosition      `json:"position"`
	JournalFirst         uint64                  `json:"journalFirst"`
	Generation           uint64                  `json:"generation"`
	ParentGeneration     uint64                  `json:"parentGeneration"`
	ParentPayloadDigest  string                  `json:"parentPayloadDigest"`
	ParentArtifactDigest string                  `json:"parentArtifactDigest"`
	Content              CheckpointContentPolicy `json:"content"`
	PayloadBytes         uint64                  `json:"payloadBytes"`
	Records              uint64                  `json:"records"`
	ArtifactBytes        uint64                  `json:"artifactBytes"`
	PayloadDigest        string                  `json:"payloadDigest"`
}

func publicCheckpointHeader(h checkpointHeader) CheckpointHeader {
	h = copyCheckpointHeader(h)
	return CheckpointHeader{
		Magic: h.Magic, Major: h.Major, Minor: h.Minor, MinimumReader: h.MinimumReader,
		Profile: h.Profile, RequiredFeatures: h.RequiredFeatures, CheckpointID: h.CheckpointID,
		StoreID: h.StoreID, CollaborationID: h.CollaborationID, Position: CheckpointPosition(h.Position),
		JournalFirst: h.JournalFirst, Generation: h.Generation, ParentGeneration: h.ParentGeneration,
		ParentPayloadDigest: h.ParentPayloadDigest, ParentArtifactDigest: h.ParentArtifactDigest,
		Content: CheckpointContentPolicy(h.Content), PayloadBytes: h.PayloadBytes, Records: h.Records,
		ArtifactBytes: h.ArtifactBytes, PayloadDigest: h.PayloadDigest,
	}
}

// Checkpoint holds one immutable validated artifact. Its zero value is invalid.
// Every data accessor returns an independent copy; handles remain readable after
// their source store closes. Stored policies and lineage remain inert data.
type Checkpoint struct{ candidate *checkpointCandidate }

// ReadCheckpoint reads a bounded canonical whole-history artifact using the
// SDK-owned schema. It does not prepare agents, call models/tools/policies,
// restore a collaboration, replay effects or establish runtime capture coverage.
// The caller owns r and remains responsible for closing it when applicable.
func ReadCheckpoint(r io.Reader, limits CheckpointReadLimits) (*Checkpoint, error) {
	if r == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "read_source", nil)
	}
	codec, err := newCheckpointDocumentCodec(checkpointReadLimits(limits))
	if err != nil {
		return nil, err
	}
	c, err := codec.decode(r)
	if err != nil {
		return nil, err
	}
	return &Checkpoint{candidate: c}, nil
}

// Header returns copied metadata, or a zero header for an invalid handle.
func (c *Checkpoint) Header() CheckpointHeader {
	if c == nil || c.candidate == nil {
		return CheckpointHeader{}
	}
	return publicCheckpointHeader(c.candidate.envelope.Header)
}

// ArtifactDigest returns the identity of the exact canonical envelope bytes.
func (c *Checkpoint) ArtifactDigest() string {
	if c == nil || c.candidate == nil {
		return ""
	}
	return c.candidate.artifactDigest
}

// Bytes returns a copy of the entire canonical artifact, including its newline.
func (c *Checkpoint) Bytes() []byte {
	if c == nil || c.candidate == nil {
		return nil
	}
	return append([]byte(nil), c.candidate.bytes...)
}

// Payload returns copied canonical JSON describing the validated closed history.
// Descriptions of host policies and authority never install or execute them.
func (c *Checkpoint) Payload() json.RawMessage {
	if c == nil || c.candidate == nil {
		return nil
	}
	return append(json.RawMessage(nil), c.candidate.envelope.Payload...)
}

// CheckpointStoreLimits bound accepted operations and cumulative candidate bytes
// during one open store lifetime. Zero selects 65536 operations and 1 GiB.
type CheckpointStoreLimits struct {
	MaxOperations uint64
	MaxTotalBytes uint64
}

// CheckpointStoreOptions supplies finite caller-owned reader/storage ceilings.
type CheckpointStoreOptions struct {
	ReadLimits CheckpointReadLimits
	Limits     CheckpointStoreLimits
}

// CheckpointStore explicitly owns filesystem descriptors and writer exclusion.
// The caller must Close it; no collaboration or orchestrator takes ownership.
// One physical operation runs at a time; concurrent operations can return Busy.
// There is no background worker or automatic retry/confirmation.
type CheckpointStore struct{ store *checkpointStore }

// OpenCheckpointStore opens a private existing directory and a safe artifact
// path. Existing bytes are validated but remain Pending until explicit Confirm.
// The SDK does not create the directory. Platform support is explicit.
func OpenCheckpointStore(path string, options CheckpointStoreOptions) (*CheckpointStore, error) {
	codec, err := newCheckpointDocumentCodec(checkpointReadLimits(options.ReadLimits))
	if err != nil {
		return nil, err
	}
	limits, err := (checkpointStoreLimits(options.Limits)).normalized()
	if err != nil {
		return nil, err
	}
	files, err := openCheckpointFileOperations(path)
	if err != nil {
		return nil, err
	}
	s, err := newCheckpointStore(files, codec, limits)
	if err != nil {
		return nil, err
	}
	return &CheckpointStore{store: s}, nil
}

// CheckpointStoreSnapshot separates confirmed bytes from an uncertain candidate.
// Assigning its fields cannot mutate the store or the immutable handles.
type CheckpointStoreSnapshot struct {
	Confirmed *Checkpoint
	Pending   *Checkpoint
}

func publicCheckpoint(c *checkpointCandidate) *Checkpoint {
	if c == nil {
		return nil
	}
	return &Checkpoint{candidate: c}
}

// Snapshot copies stored candidates without reading live runtime owners or
// confirming durability. It consumes one bounded store operation.
func (s *CheckpointStore) Snapshot(ctx context.Context) (CheckpointStoreSnapshot, error) {
	if s == nil || s.store == nil {
		return CheckpointStoreSnapshot{}, checkpointFailure(errCheckpointInvalid, "store_handle", nil)
	}
	confirmed, pending, err := s.store.snapshot(ctx)
	return CheckpointStoreSnapshot{Confirmed: publicCheckpoint(confirmed), Pending: publicCheckpoint(pending)}, err
}

// CheckpointDurabilityReceipt is immutable evidence for one exact artifact.
// Confirmed means the store synchronized and read back those bytes. It is
// separate from admission/output receipts and never proves external effects.
type CheckpointDurabilityReceipt struct{ receipt checkpointDurabilityReceipt }

func (r CheckpointDurabilityReceipt) Header() CheckpointHeader {
	return publicCheckpointHeader(r.receipt.Header)
}
func (r CheckpointDurabilityReceipt) ArtifactDigest() string { return r.receipt.ArtifactDigest }
func (r CheckpointDurabilityReceipt) Confirmed() bool        { return r.receipt.Confirmed }

// Commit validates and atomically stores the candidate with parent CAS. It
// preserves the candidate's original identity and does not generate a new cut.
// A nonzero receipt can accompany ErrCheckpointUnconfirmed; use Snapshot and
// Confirm for that exact pending artifact rather than retrying publication.
func (s *CheckpointStore) Commit(ctx context.Context, c *Checkpoint) (CheckpointDurabilityReceipt, error) {
	if s == nil || s.store == nil || c == nil || c.candidate == nil {
		return CheckpointDurabilityReceipt{}, checkpointFailure(errCheckpointInvalid, "store_candidate", nil)
	}
	r, err := s.store.commit(ctx, c.candidate)
	return CheckpointDurabilityReceipt{receipt: r}, err
}

// Confirm synchronizes only the exact pending artifact digest and bytes; it
// never retries a write or changes checkpoint IDs, generations or lineage.
func (s *CheckpointStore) Confirm(ctx context.Context, artifactDigest string) (CheckpointDurabilityReceipt, error) {
	if s == nil || s.store == nil {
		return CheckpointDurabilityReceipt{}, checkpointFailure(errCheckpointInvalid, "store_handle", nil)
	}
	r, err := s.store.confirm(ctx, artifactDigest)
	return CheckpointDurabilityReceipt{receipt: r}, err
}

// Close stops admission, joins any physical operation and releases descriptors
// and writer exclusion. Previously returned checkpoint handles remain readable.
func (s *CheckpointStore) Close() error {
	if s == nil || s.store == nil {
		return checkpointFailure(errCheckpointInvalid, "store_handle", nil)
	}
	return s.store.close()
}
