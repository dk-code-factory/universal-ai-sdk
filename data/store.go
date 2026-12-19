package data

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"
)

type storedDefinition struct {
	LifecycleEpoch   uint64 `json:"LifecycleEpoch,omitempty"`
	LifecycleVersion uint64
	RankingPolicyID  string `json:"RankingPolicyID,omitempty"`
	HasCustomRank    bool   `json:"HasCustomRank,omitempty"`
	Retention        RetentionPolicy
	Name             string
	Description      string
	ContractID       string
	KeyID            string
	Schema           string
	Scope            Scope
	Revision         string
	Mode             StorageMode
}
type storedInstance struct {
	Address     Address
	Head        SnapshotID
	Heads       map[string]SnapshotID
	Generation  uint64
	Revision    uint64
	Desired     map[string]uint64
	LastAccess  time.Time
	LastSuccess time.Time
	Override    uint64
}
type storedSnapshot struct {
	Decisions     map[RecordID]ProposalID
	Contributions contributions
	Info          SnapshotInfo
	ContractID    string
	Records       map[string]Record[json.RawMessage]
	LastAccess    time.Time
}
type storedProposal struct {
	RebuildCost        *RebuildCost `json:"RebuildCost,omitempty"`
	TargetSelector     string
	Contributions      contributions
	RunFence           uint64
	RunOwner           string
	DefinitionRevision string
	State              ProposalState[json.RawMessage]
	Address            Address
	Origin             Origin
	Authority          *storedAuthority
	Digest             string
	Receipts           map[string]storedReceipt
	Grants             []OverrideGrant
	Owner              string
	Fence              uint64
	Lease              time.Time
	Manifest           *SourceManifest
	BuildKey           string
	Selector           string
	Generation         uint64
}
type storedDecision struct {
	Origin      Origin
	Authority   *storedAuthority
	CreatedAt   time.Time
	FailureCode string
	Address     Address
	State       ProposalStatus
	Submission  Submission
	Decision    ReviewDecision
	Grants      []OverrideGrant
	Snapshot    SnapshotID
	Receipts    map[string]storedReceipt
	UpdatedAt   time.Time
}
type storedReceipt struct {
	ExpectedRevision uint64
	Digest           string
	Submission       Submission
	Base             SnapshotID
}
type storedAuthority struct {
	Selector string
	Binding  string
	Scope    Scope
	Writes   WritePolicy
}
type storedRun struct {
	RebuildCost        *RebuildCost `json:"RebuildCost,omitempty"`
	Base               SnapshotID
	DefinitionRevision string
	Targets            map[string]uint64
	Outcome            RunOutcome
	Address            Address
	Owner              string
	Fence              uint64
	Lease              time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
	BuildKey           string
	Selector           string
	Generation         uint64
	Manifest           SourceManifest
	Inputs             []string
}
type storedPin struct {
	Snapshot SnapshotID
	Owner    string
	Expires  time.Time
	Name     string
	Run      RunID
}
type storeState struct {
	Lifecycle    map[string]*storedLifecycle
	DurablePins  map[string]storedDurablePin
	Format       int
	Definitions  map[string]storedDefinition
	Instances    map[string]*storedInstance
	Snapshots    map[SnapshotID]*storedSnapshot
	Proposals    map[ProposalID]*storedProposal
	Decisions    map[ProposalID]storedDecision
	Runs         map[RunID]*storedRun
	Sources      map[SourceRevisionID]SourceRevision
	SourceOwners map[SourceRevisionID][]string
	Requests     map[string]string
	Builds       map[string]RunID
	Pins         map[string]storedPin
}

func emptyState() *storeState {
	return &storeState{Lifecycle: map[string]*storedLifecycle{}, DurablePins: map[string]storedDurablePin{}, Format: 1, Definitions: map[string]storedDefinition{}, Instances: map[string]*storedInstance{}, Snapshots: map[SnapshotID]*storedSnapshot{}, Proposals: map[ProposalID]*storedProposal{}, Decisions: map[ProposalID]storedDecision{}, Runs: map[RunID]*storedRun{}, Sources: map[SourceRevisionID]SourceRevision{}, SourceOwners: map[SourceRevisionID][]string{}, Requests: map[string]string{}, Builds: map[string]RunID{}, Pins: map[string]storedPin{}}
}

type Store struct {
	// fault is an internal test seam; production stores leave it nil.
	fault     func(string) error
	mu        sync.Mutex
	state     *storeState
	options   StoreOptions
	directory string
	closed    bool
	lock      fileLocker
}
type fileLocker interface {
	acquire(context.Context, bool) error
	release() error
	close() error
}

func storeOptions(o StoreOptions) (StoreOptions, error) {
	if o.MaxBytes < 0 || o.MaxTransactionBytes < 0 {
		return o, ErrInvalidConfig
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = 1 << 30
	}
	if o.MaxTransactionBytes == 0 {
		o.MaxTransactionBytes = 64 << 20
	}
	return o, nil
}
func NewMemoryStore(options StoreOptions) (*Store, error) {
	o, e := storeOptions(options)
	if e != nil {
		return nil, e
	}
	return &Store{state: emptyState(), options: o}, nil
}
func OpenFileStore(ctx context.Context, directory string, options StoreOptions) (*Store, error) {
	s, e := NewMemoryStore(options)
	if e != nil {
		return nil, e
	}
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory {
		return nil, ErrInvalidConfig
	}
	lock, e := openFileLock(directory)
	if e != nil {
		return nil, e
	}
	s.lock = lock
	s.directory = directory
	if e = s.update(ctx, func(*storeState) error { return nil }); e != nil {
		_ = lock.close()
		return nil, e
	}
	return s, nil
}
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.lock != nil {
		return s.lock.close()
	}
	return nil
}
func (s *Store) read(ctx context.Context, f func(*storeState) error) error {
	return s.transact(ctx, false, f)
}
func (s *Store) update(ctx context.Context, f func(*storeState) error) error {
	return s.transact(ctx, true, f)
}

// Callbacks are internal, bounded state operations. User callbacks and source
// network I/O run outside transactions; file-store disk I/O runs under the lock.
// A failed mutation cannot change the memory store.
func (s *Store) transact(ctx context.Context, write bool, f func(*storeState) error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.lock != nil {
		if e := s.lock.acquire(ctx, write); e != nil {
			return e
		}
		defer s.lock.release()
		if e := s.load(); e != nil {
			return e
		}
	}
	state := s.state
	if write {
		state = copyJSON(state)
	}
	if e := f(state); e != nil {
		return e
	}
	if !write {
		return nil
	}
	documents, manifest, total, err := encodeState(state)
	if err != nil {
		return err
	}
	oldDocuments, _, _, err := encodeState(s.state)
	if err != nil {
		return err
	}
	transactionBytes := int64(len(manifest))
	for key, document := range documents {
		if !reflect.DeepEqual(document, oldDocuments[key]) {
			transactionBytes += int64(len(document))
		}
	}
	lifecycleBytes, err := lifecycleTransactionCapacity(state)
	if err != nil {
		return err
	}
	if transactionBytes > s.options.MaxTransactionBytes || int64(len(manifest))+lifecycleBytes > s.options.MaxTransactionBytes || total > s.options.MaxBytes {
		return ErrLimit
	}
	if s.lock != nil {
		if err = s.commit(documents, manifest); err != nil {
			return err
		}
	}

	s.state = state
	return nil
}

type diskRoot struct {
	Format    int    `json:"format"`
	Object    string `json:"object"`
	Operation string `json:"operation"`
}

type generationManifest struct {
	Format      int
	Collections map[string]map[string]string
}

// Each state entry is immutable content; generation manifests contain only hashes.
// Transaction limits count new objects rather than repeatedly counting history.
// The byte charge reserves bounded metadata growth; persisted objects stay exact.
func encodeState(state *storeState) (map[string][]byte, []byte, int64, error) {
	documents := map[string][]byte{}
	manifest := generationManifest{Format: 1, Collections: map[string]map[string]string{}}
	value := reflect.ValueOf(state).Elem()
	kind := value.Type()
	total := int64(0)
	for field := 0; field < value.NumField(); field++ {
		name := kind.Field(field).Name
		if name == "Format" {
			continue
		}
		collection := value.Field(field)
		entries := map[string]string{}
		iterator := collection.MapRange()
		for iterator.Next() {
			key := iterator.Key().String()
			entry := iterator.Value().Interface()
			document, err := json.Marshal(entry)
			if err != nil {
				return nil, nil, 0, ErrInvalidRecord
			}
			hash := digest(json.RawMessage(document))
			entries[key] = hash
			documents[name+":"+key] = document
			capacity, err := json.Marshal(retainedMetadataCapacity(entry))
			if err != nil {
				return nil, nil, 0, ErrInvalidRecord
			}
			total += int64(max(len(document), len(capacity)))
		}
		manifest.Collections[name] = entries
	}
	encoded, err := json.Marshal(manifest)
	total += int64(len(encoded))
	return documents, encoded, total, err
}

// A growing manifest must preserve room for each pending claim and live pin
// renewal, even when its document exceeds the mutation being admitted.
func lifecycleTransactionCapacity(st *storeState) (int64, error) {
	var largest int64
	include := func(value any) error {
		encoded, err := json.Marshal(retainedMetadataCapacity(value))
		if err != nil {
			return ErrInvalidRecord
		}
		largest = max(largest, int64(len(encoded)))
		return nil
	}
	for _, proposal := range st.Proposals {
		if pendingProposal(proposal.State.Status) {
			if err := include(proposal); err != nil {
				return 0, err
			}
		}
	}
	for _, run := range st.Runs {
		if run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning {
			if err := include(run); err != nil {
				return 0, err
			}
		}
	}
	now := time.Now()
	for _, pin := range st.Pins {
		if pin.Expires.After(now) {
			if err := include(pin); err != nil {
				return 0, err
			}
		}
	}
	return largest, nil
}
func (s *Store) load() error {
	b, e := readPrivateFile(filepath.Join(s.directory, "root.json"), 4096)
	if os.IsNotExist(e) {
		s.state = emptyState()
		return nil
	}
	if e != nil {
		return fmt.Errorf("data: root read failed")
	}
	var root diskRoot
	if json.Unmarshal(b, &root) != nil || root.Format != 1 {
		return ErrContractMismatch
	}
	manifestBytes, e := s.readObject(root.Object)
	if e != nil {
		return e
	}
	var manifest generationManifest
	if json.Unmarshal(manifestBytes, &manifest) != nil || manifest.Format != 1 {
		return ErrContractMismatch
	}
	wire := map[string]any{"Format": 1}
	for name, entries := range manifest.Collections {
		collection := map[string]json.RawMessage{}
		for key, hash := range entries {
			document, e := s.readObject(hash)
			if e != nil {
				return e
			}
			collection[key] = document
		}
		wire[name] = collection
	}
	b, e = json.Marshal(wire)
	if e != nil {
		return ErrContractMismatch
	}
	var state storeState
	if json.Unmarshal(b, &state) != nil || state.Format != 1 || state.Definitions == nil || state.Pins == nil || state.Instances == nil || state.Proposals == nil || state.Snapshots == nil || state.Runs == nil || state.Sources == nil || state.Requests == nil || state.Builds == nil {
		return ErrContractMismatch
	}
	if state.Lifecycle == nil {
		state.Lifecycle = map[string]*storedLifecycle{}
	}
	if state.DurablePins == nil {
		state.DurablePins = map[string]storedDurablePin{}
	}
	if state.Decisions == nil {
		state.Decisions = map[ProposalID]storedDecision{}
	}
	if state.SourceOwners == nil {
		state.SourceOwners = map[SourceRevisionID][]string{}
	}
	s.state = &state
	return nil
}
func (s *Store) readObject(hash string) ([]byte, error) {
	if len(hash) != 64 {
		return nil, ErrContractMismatch
	}
	for _, r := range hash {
		if !(r >= 'a' && r <= 'f' || r >= '0' && r <= '9') {
			return nil, ErrContractMismatch
		}
	}
	b, e := readPrivateFile(filepath.Join(s.directory, "objects", hash), s.options.MaxBytes)
	if e != nil {
		return nil, fmt.Errorf("data: object read failed")
	}
	if digest(json.RawMessage(b)) != hash {
		return nil, ErrContractMismatch
	}
	return b, nil
}

func readPrivateFile(name string, max int64) ([]byte, error) {
	info, e := os.Lstat(name)
	if e != nil {
		return nil, e
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return nil, ErrInvalidConfig
	}
	if info.Size() > max {
		return nil, ErrLimit
	}
	f, e := os.Open(name)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	actual, e := f.Stat()
	if e != nil || !os.SameFile(info, actual) {
		return nil, ErrConflict
	}
	b, e := readBounded(f, max)
	if e != nil {
		return nil, e
	}
	if int64(len(b)) > max {
		return nil, ErrLimit
	}
	return b, nil
}

// readBounded checks the first excess byte without overflowing an accepted limit.
func readBounded(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) == max {
		var extra [1]byte
		n, err := io.ReadFull(r, extra[:])
		if n != 0 {
			return nil, ErrLimit
		}
		if err != io.EOF {
			return nil, err
		}
	}
	return b, nil
}

func syncDirectory(directory string) error {
	f, e := os.Open(directory)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}
func writeSynced(directory, pattern string, b []byte) (name string, err error) {
	f, e := os.CreateTemp(directory, pattern)
	if e != nil {
		return "", e
	}
	name = f.Name()
	defer func() {
		_ = f.Close()
		if err != nil {
			_ = os.Remove(name)
		}
	}()
	if _, e = f.Write(b); e != nil {
		return name, e
	}
	if e = f.Sync(); e != nil {
		return name, e
	}
	return name, f.Close()
}
func (s *Store) commit(documents map[string][]byte, manifest []byte) error {
	objects := filepath.Join(s.directory, "objects")
	live := map[string]bool{}
	publishObject := func(b []byte) (string, error) {
		hash := digest(json.RawMessage(b))
		live[hash] = true
		target := filepath.Join(objects, hash)
		if _, e := os.Stat(target); os.IsNotExist(e) {
			temp, e := writeSynced(objects, ".object-", b)
			if e != nil {
				return "", fmt.Errorf("data: object write failed")
			}
			if e = os.Rename(temp, target); e != nil {
				_ = os.Remove(temp)
				return "", fmt.Errorf("data: object publication failed")
			}
		}
		return hash, nil
	}
	for _, document := range documents {
		if _, e := publishObject(document); e != nil {
			return e
		}
	}
	hash, e := publishObject(manifest)
	if e != nil {
		return e
	}
	if syncDirectory(objects) != nil {
		return fmt.Errorf("data: object sync failed")
	}
	if s.fault != nil {
		if e := s.fault("after_objects"); e != nil {
			return e
		}
	}
	root, _ := json.Marshal(diskRoot{1, hash, newID()})
	temp, e := writeSynced(s.directory, ".root-", root)
	if e != nil {
		return fmt.Errorf("data: root write failed")
	}
	if e = os.Rename(temp, filepath.Join(s.directory, "root.json")); e != nil {
		_ = os.Remove(temp)
		return fmt.Errorf("data: root publication failed")
	}
	if s.fault != nil {
		if e := s.fault("after_root"); e != nil {
			return ErrCommitUncertain
		}
	}
	if syncDirectory(s.directory) != nil {
		return ErrCommitUncertain
	}
	if s.fault != nil {
		if e := s.fault("after_sync"); e != nil {
			return ErrCommitUncertain
		}
	}
	entries, _ := os.ReadDir(objects)
	for _, entry := range entries {
		if !live[entry.Name()] && !entry.IsDir() {
			_ = os.Remove(filepath.Join(objects, entry.Name()))
		}
	}
	return nil
}

func addressKey(a Address) string               { return digest(a) }
func definitionKey(namespace, id string) string { return digest([]string{namespace, id}) }
func ensureInstance(st *storeState, a Address, contractID string) *storedInstance {
	key := addressKey(a)
	if i := st.Instances[key]; i != nil && st.Snapshots[i.Head] != nil {
		return i
	}
	now := time.Now().UTC()
	id := SnapshotID(newID())
	info := SnapshotInfo{ID: id, Address: a, CreatedAt: now}
	st.Snapshots[id] = &storedSnapshot{Info: info, ContractID: contractID, Records: map[string]Record[json.RawMessage]{}, LastAccess: now}
	i := &storedInstance{Address: a, Head: id, Heads: map[string]SnapshotID{}, Desired: map[string]uint64{}, LastAccess: now}
	if old := st.Instances[key]; old != nil {
		old.Head = id
		old.LastAccess = now
		return old
	}
	st.Instances[key] = i
	return i
}
