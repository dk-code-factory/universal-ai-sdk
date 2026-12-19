// Package data provides typed, guarded datasets and role-bound agent tools.
// Register definitions before starting a Catalog. Close catalogs before stores.
package data

import (
	"context"
	"encoding/json"
	"errors"
	agents "github.com/dkropachev/universal-ai-sdk"
	"time"
)

var (
	ErrInvalidConfig    = errors.New("data: invalid configuration")
	ErrInvalidKey       = errors.New("data: invalid key")
	ErrContractMismatch = errors.New("data: contract mismatch")
	ErrInvalidRecord    = errors.New("data: invalid record")
	ErrNotFound         = errors.New("data: not found")
	ErrForbidden        = errors.New("data: forbidden")
	ErrConflict         = errors.New("data: conflict")
	ErrStale            = errors.New("data: stale")
	ErrCursorExpired    = errors.New("data: cursor expired")
	ErrLimit            = errors.New("data: limit exceeded")
	ErrBusy             = errors.New("data: busy")
	ErrClosed           = errors.New("data: closed")
	ErrInterrupted      = errors.New("data: interrupted")
	ErrCommitUncertain  = errors.New("data: commit uncertain")
)

type RecordID string
type SnapshotID string
type ProposalID string
type RunID string
type SourceRevisionID string
type GrantID string

type StorageMode string

const (
	Durable   StorageMode = "durable"
	Cache     StorageMode = "cache"
	Ephemeral StorageMode = "ephemeral"
)

type Freshness string

const (
	RequireCurrent Freshness = "require_current"
	AllowStale     Freshness = "allow_stale"
	CachedOnly     Freshness = "cached_only"
)

type ReadConsistency string

const (
	Pinned         ReadConsistency = "pinned"
	ReadYourWrites ReadConsistency = "read_your_writes"
	Latest         ReadConsistency = "latest"
)

type ConcurrencyPolicy string

const (
	Revalidate  ConcurrencyPolicy = "revalidate"
	RejectStale ConcurrencyPolicy = "reject_stale"
)

type Address struct {
	Namespace  string `json:"namespace"`
	PipelineID string `json:"pipeline_id"`
	DataKey    string `json:"data_key"`
}
type Scope struct {
	Labels map[string]string `json:"labels,omitempty"`
	Paths  []string          `json:"paths,omitempty"`
}
type Record[T any] struct {
	ID       RecordID    `json:"id,omitempty"`
	Revision uint64      `json:"revision,omitempty"`
	Key      string      `json:"key"`
	Title    string      `json:"title"`
	Context  string      `json:"context"`
	Value    T           `json:"value"`
	Scope    Scope       `json:"scope,omitempty"`
	Sources  []SourceRef `json:"sources,omitempty"`
}
type SourceRef struct {
	URI      string `json:"uri"`
	Revision string `json:"revision,omitempty"`
	Location string `json:"location,omitempty"`
	Quote    string `json:"quote,omitempty"`
}
type RecordSummary struct {
	ID       RecordID `json:"id"`
	Revision uint64   `json:"revision"`
	Key      string   `json:"key"`
	Title    string   `json:"title"`
	Scope    Scope    `json:"scope"`
}
type SourceSelection map[string]SourceSelector
type SourceSelector struct {
	Ref      string           `json:"ref,omitempty"`
	Revision SourceRevisionID `json:"revision,omitempty"`
}
type SourceManifest struct {
	Bindings []ManifestBinding `json:"bindings,omitempty"`
}
type ManifestBinding struct {
	InputID   string           `json:"input_id"`
	BindingID string           `json:"binding_id"`
	Revision  SourceRevisionID `json:"revision"`
}
type SnapshotInfo struct {
	RebuildCost   *RebuildCost   `json:"rebuild_cost,omitempty"`
	ID            SnapshotID     `json:"id"`
	Address       Address        `json:"address"`
	Revision      uint64         `json:"revision"`
	CreatedAt     time.Time      `json:"created_at"`
	Manifest      SourceManifest `json:"manifest"`
	BuildKey      string         `json:"build_key,omitempty"`
	RefreshStatus RunStatus      `json:"refresh_status,omitempty"`
}
type InstanceInfo struct {
	Address          Address        `json:"address"`
	PipelineName     string         `json:"pipeline_name"`
	Description      string         `json:"description"`
	Scope            Scope          `json:"scope"`
	CurrentSnapshots []SnapshotInfo `json:"current_snapshots"`
}
type Query struct {
	Scope  Scope  `json:"scope,omitempty"`
	Search string `json:"search,omitempty"`
	Limit  int    `json:"limit,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}
type InstanceQuery struct {
	PipelineID string
	Scope      Scope
	Limit      int
	Cursor     string
}
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}
type AcquireOptions struct {
	Sources   SourceSelection
	Freshness Freshness
}

type Operation string

const (
	OpList           Operation = "list"
	OpGet            Operation = "get"
	OpSearch         Operation = "search"
	OpExport         Operation = "export"
	OpPropose        Operation = "propose"
	OpProposalStatus Operation = "proposal_status"
	OpReviseProposal Operation = "revise_proposal"
)

var operations = []Operation{OpList, OpGet, OpSearch, OpExport, OpPropose, OpProposalStatus, OpReviseProposal}

type WritePolicy struct {
	AllowCreate    bool
	AllowUpdate    bool
	AllowDelete    bool
	RequireSources bool
}
type AccessPolicy struct {
	Operations []Operation
	Scope      Scope
	Writes     WritePolicy
}

func ReaderPolicy() AccessPolicy {
	return AccessPolicy{Operations: append([]Operation(nil), operations[:4]...)}
}
func ContributorPolicy() AccessPolicy {
	return AccessPolicy{Operations: append([]Operation(nil), operations[4:]...), Writes: WritePolicy{AllowCreate: true, RequireSources: true}}
}
func EditorPolicy() AccessPolicy {
	return AccessPolicy{Operations: append([]Operation(nil), operations...), Writes: WritePolicy{AllowCreate: true, AllowUpdate: true, AllowDelete: true}}
}

type AccessOptions struct {
	Role        string
	Scope       Scope
	Principal   string
	ToolPrefix  string
	Sources     SourceSelection
	Freshness   Freshness
	Consistency ReadConsistency
}

type ChangeKind string

const (
	Put           ChangeKind = "put"
	Delete        ChangeKind = "delete"
	RetractSource ChangeKind = "retract_source"
)

type Change[T any] struct {
	Kind             ChangeKind       `json:"kind"`
	Key              string           `json:"key,omitempty"`
	ExpectedRevision uint64           `json:"expected_revision,omitempty"`
	Record           *Record[T]       `json:"record,omitempty"`
	SourceRevision   SourceRevisionID `json:"source_revision,omitempty"`
}
type Proposal[T any] struct {
	RequestKey string      `json:"request_key"`
	Base       SnapshotID  `json:"base,omitempty"`
	Changes    []Change[T] `json:"changes"`
}
type Submission struct {
	ID       ProposalID `json:"id"`
	Revision uint64     `json:"revision"`
	RunID    RunID      `json:"run_id,omitempty"`
}
type ProposalStatus string

const (
	Queued           ProposalStatus = "queued"
	Reviewing        ProposalStatus = "reviewing"
	ChangesRequested ProposalStatus = "changes_requested"
	Conflicted       ProposalStatus = "conflicted"
	Rejected         ProposalStatus = "rejected"
	Published        ProposalStatus = "published"
	Cancelled        ProposalStatus = "cancelled"
	Failed           ProposalStatus = "failed"
	Interrupted      ProposalStatus = "interrupted"
)

type ProposalState[T any] struct {
	Submission        Submission     `json:"submission"`
	Proposal          Proposal[T]    `json:"proposal"`
	Status            ProposalStatus `json:"status"`
	Decision          ReviewDecision `json:"decision"`
	PublishedSnapshot SnapshotID     `json:"published_snapshot,omitempty"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
	FailureCode       string         `json:"failure_code,omitempty"`
	HistoryPruned     bool           `json:"history_pruned,omitempty"`
}
type Origin struct {
	Principal string `json:"principal,omitempty"`
	Role      string `json:"role,omitempty"`
	InputID   string `json:"input_id,omitempty"`
	RunID     RunID  `json:"run_id,omitempty"`
}
type Guard[K, T any] interface {
	Review(context.Context, ReviewRequest[K, T]) (ReviewDecision, error)
}
type GuardFunc[K, T any] func(context.Context, ReviewRequest[K, T]) (ReviewDecision, error)

func (f GuardFunc[K, T]) Review(ctx context.Context, r ReviewRequest[K, T]) (ReviewDecision, error) {
	return f(ctx, r)
}

type ReviewRequest[K, T any] struct {
	Key      K
	Proposal Proposal[T]
	Current  *ReadView[T]
	Origin   Origin
	Grants   []OverrideGrant
}
type ReviewKind string

const (
	Accept         ReviewKind = "accept"
	Reject         ReviewKind = "reject"
	RequestChanges ReviewKind = "request_changes"
	ReportConflict ReviewKind = "report_conflict"
)

type RepairRequest struct {
	ChangeIndex int    `json:"change_index"`
	Correction  string `json:"correction"`
}
type ConflictRecord struct {
	ID       RecordID `json:"id"`
	Revision uint64   `json:"revision"`
}
type Conflict struct {
	ID          string           `json:"id"`
	Reason      string           `json:"reason"`
	ChangeIndex int              `json:"change_index"`
	Records     []ConflictRecord `json:"records,omitempty"`
}
type ReviewDecision struct {
	Kind      ReviewKind      `json:"kind"`
	Reason    string          `json:"reason,omitempty"`
	Repairs   []RepairRequest `json:"repairs,omitempty"`
	Conflicts []Conflict      `json:"conflicts,omitempty"`
}
type ConflictRef struct {
	ID      string           `json:"id"`
	Records []ConflictRecord `json:"records,omitempty"`
}
type Approval struct {
	RequestKey       string        `json:"request_key"`
	ProposalID       ProposalID    `json:"proposal_id"`
	ProposalRevision uint64        `json:"proposal_revision"`
	Conflicts        []ConflictRef `json:"conflicts"`
	Actor            string        `json:"actor"`
	Reason           string        `json:"reason"`
	ExpiresAt        time.Time     `json:"expires_at"`
}
type OverrideGrant struct {
	Approval
	ID             GrantID `json:"id"`
	ProposalDigest string  `json:"proposal_digest"`
}
type ResolutionKind string

const (
	KeepExisting    ResolutionKind = "keep_existing"
	UseProposed     ResolutionKind = "use_proposed"
	ReplaceProposal ResolutionKind = "replace_proposal"
	Unresolved      ResolutionKind = "unresolved"
)

type Resolution[T any] struct {
	Kind     ResolutionKind
	Proposal *Proposal[T]
	Reason   string
}
type Resolver[K, T any] interface {
	Resolve(context.Context, ReviewRequest[K, T], []Conflict) (Resolution[T], error)
}
type ResolverFunc[K, T any] func(context.Context, ReviewRequest[K, T], []Conflict) (Resolution[T], error)

func (f ResolverFunc[K, T]) Resolve(ctx context.Context, r ReviewRequest[K, T], c []Conflict) (Resolution[T], error) {
	return f(ctx, r, c)
}

type PipelineSpec[K, T any] struct {
	ID          string
	Name        string
	Description string
	Revision    string
	Key         KeyCodec[K]
	Contract    Contract[T]
	Scope       Scope
	Mode        StorageMode
	Inputs      []Input[K, T]
	Guard       Guard[K, T]
	Resolver    Resolver[K, T]
	Roles       map[string]AccessPolicy
	Concurrency ConcurrencyPolicy
	Retention   *RetentionPolicy
	Limits      Limits
}
type Options struct {
	Store     *Store
	Namespace string
	Agents    agents.Options
	Limits    Limits
	OnEvent   func(Event)
}
type StoreOptions struct {
	MaxBytes            int64
	MaxTransactionBytes int64
}
type Limits struct {
	MaxPendingRuns      int
	MaxPendingProposals int
	MaxRecordBytes      int
	MaxProposalBytes    int
	MaxSourceBytes      int
	MaxExportBytes      int
	MaxPageSize         int
	MaxCursorPins       int
	MaxRepairs          int
	MaxRevalidations    int
	MaxRunDuration      time.Duration
}

type Source interface {
	Capture(context.Context, CaptureRequest) (SourceRevision, error)
}
type CaptureRequest struct {
	Selector SourceSelector
	Previous *SourceRevision
	MaxBytes int
}
type SourceRevision struct {
	ContentOmitted bool              `json:"content_omitted,omitempty"`
	ID             SourceRevisionID  `json:"id"`
	Identity       string            `json:"identity"`
	Digest         string            `json:"digest"`
	Content        []byte            `json:"content,omitempty"`
	MediaType      string            `json:"media_type,omitempty"`
	URI            string            `json:"uri"`
	CapturedAt     time.Time         `json:"captured_at"`
	Origin         map[string]string `json:"origin,omitempty"`
	Absent         bool              `json:"absent,omitempty"`
	Upstream       *SnapshotInfo     `json:"upstream,omitempty"`
}
type SourceBinding struct {
	ID     string
	Source Source
}
type SourceResolver[K any] func(context.Context, K, SourceSelection) ([]SourceBinding, error)
type Input[K, T any] struct {
	ID       string
	Revision string
	Sources  SourceResolver[K]
	Ingest   Ingestor[K, T]
	Triggers TriggerPolicy[K]
}
type Ingestor[K, T any] interface {
	Ingest(context.Context, IngestRequest[K, T]) (Proposal[T], error)
}
type IngestorFunc[K, T any] func(context.Context, IngestRequest[K, T]) (Proposal[T], error)

func (f IngestorFunc[K, T]) Ingest(ctx context.Context, r IngestRequest[K, T]) (Proposal[T], error) {
	return f(ctx, r)
}

type IngestRequest[K, T any] struct {
	Key      K
	Sources  []SourceRevision
	Current  *ReadView[T]
	Previous SourceManifest
	Repair   *ReviewDecision
}
type AgentSpec struct{ Config agents.AgentConfig }

type TriggerKind string

const (
	AccessEvent         TriggerKind = "access"
	SourceChange        TriggerKind = "source_change"
	PollEvent           TriggerKind = "poll"
	IntervalEvent       TriggerKind = "interval"
	UpstreamPublication TriggerKind = "upstream_publication"
	HostSignal          TriggerKind = "host_signal"
)

type TriggerEvent struct {
	ID      string          `json:"id"`
	Kind    TriggerKind     `json:"kind"`
	Payload json.RawMessage `json:"payload,omitempty"`
}
type TriggerContext[K any] struct {
	Key               K
	Event             TriggerEvent
	Previous          SourceManifest
	Current           *SourceManifest
	LastSuccessfulRun time.Time
}
type TriggerCondition[K any] func(context.Context, TriggerContext[K]) (bool, error)
type TriggerPolicy[K any] struct {
	OnAccess   bool
	PollEvery  time.Duration
	WatchFiles bool
	Every      time.Duration
	Condition  TriggerCondition[K]
}
type RefreshOptions struct {
	event      *TriggerEvent
	Sources    SourceSelection
	InputIDs   []string
	RequestKey string
	Force      bool
}
type RunStatus string

const (
	RunQueued      RunStatus = "queued"
	RunRunning     RunStatus = "running"
	RunSucceeded   RunStatus = "succeeded"
	RunFailed      RunStatus = "failed"
	RunInterrupted RunStatus = "interrupted"
)

type RunOutcome struct {
	ID          RunID        `json:"id"`
	Status      RunStatus    `json:"status"`
	Snapshot    SnapshotID   `json:"snapshot,omitempty"`
	Proposals   []ProposalID `json:"proposals,omitempty"`
	FailureCode string       `json:"failure_code,omitempty"`
}
type Event struct {
	Kind        string
	Address     Address
	RunID       RunID
	ProposalID  ProposalID
	SnapshotID  SnapshotID
	Timestamp   time.Time
	FailureCode string
}

type Eviction string

const (
	LeastRecentlyUsed Eviction = "lru"
	OldestFirst       Eviction = "oldest_first"
	CheapestToRebuild Eviction = "cheapest_to_rebuild"
)

type EvidenceMode string

const (
	ReferenceMetadata EvidenceMode = "reference_metadata"
	CapturedEvidence  EvidenceMode = "captured_content"
)

type BudgetAction string

const (
	RejectGrowth BudgetAction = "reject_growth"
)

// HistoryThinning retains dense recent history and one snapshot per older interval.
// The zero value disables thinning. Interval must be positive when Recent is set.
// Recent may be zero for sparse older history. Snapshots at or after the current
// collection or budget time remain dense, including future timestamps.
type HistoryThinning struct {
	Recent   time.Duration
	Interval time.Duration
}

type SnapshotRetention struct {
	// CostUnit applies to CheapestToRebuild; empty selects CallbackNanoseconds.
	CostUnit CostUnit
	// With thinning enabled, KeepLast is a minimum allowance for optional history;
	// thinning may retain more. Age, idle expiry and byte budgets still apply.
	KeepLast int
	Thinning HistoryThinning
	MaxAge   time.Duration
	IdleTTL  time.Duration
	Eviction Eviction
	Rank     func(SnapshotInfo) float64 `json:"-"`
}
type SourceRetention struct {
	EvidenceMode    EvidenceMode
	UnreferencedTTL time.Duration
}
type HistoryRetention struct {
	RejectedProposalTTL time.Duration
	RunDetailsTTL       time.Duration
	DecisionTTL         time.Duration
}
type PinPolicy struct {
	LeaseDuration time.Duration
	RenewEvery    time.Duration
}
type RetentionBudget struct {
	MaxBytes int64
	OnFull   BudgetAction
}
type RetentionPolicy struct {
	Lifecycle LifecycleArchival
	Snapshots SnapshotRetention
	Sources   SourceRetention
	History   HistoryRetention
	Pins      PinPolicy
	Budget    RetentionBudget
}
type RetentionReport struct {
	Snapshots      int
	Sources        int
	Proposals      int
	Runs           int
	BytesReclaimed int64
}
