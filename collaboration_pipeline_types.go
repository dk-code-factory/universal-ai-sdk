package agents

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// ErrPipelineGraph identifies an invalid static pipeline declaration. Compilation
// never admits work or attests that a participant, tool or provider is ready.
var ErrPipelineGraph = errors.New("invalid pipeline graph")

// PipelineValueKind distinguishes genuine locally validated structured output
// from text. Text containing JSON never supplies structured evidence.
type PipelineValueKind string

const (
	PipelineText       PipelineValueKind = "text"
	PipelineStructured PipelineValueKind = "structured"
)

// PipelineValueContract bounds a value. MaxBytes must be positive. Structured
// contracts require a self-contained Schema in the existing OutputSchema dialect;
// text contracts have no Schema. AllowEmpty applies only to text. Schemas accept
// plain JSON data (including Go string-keyed maps/slices and numeric values), not
// custom marshalers, pointers or structs. Compilation copies and normalizes them.
type PipelineValueContract struct {
	Kind       PipelineValueKind
	MaxBytes   int
	AllowEmpty bool
	Schema     map[string]any
}

// PipelineValue is a typed callback value. Structured holds canonical validated
// JSON, not a provider response or an instruction to parse Text. Runtime owners
// must validate callback output against its declared contract before submission.
type PipelineValue struct {
	Kind       PipelineValueKind
	Text       string
	Structured json.RawMessage
}

// PipelineDependencyState is causal evidence, separate from WorkStatus. Skipped
// means deliberately unselected, not a fabricated native result or charge.
type PipelineDependencyState string

const (
	PipelineSucceeded PipelineDependencyState = "succeeded"
	PipelineFailed    PipelineDependencyState = "failed"
	PipelineCancelled PipelineDependencyState = "cancelled"
	PipelineSkipped   PipelineDependencyState = "skipped"
)

// PipelineDependencyInput describes copied evidence supplied by the existing
// W1/C3 owners. Selectors and labels confer no execution authority. Outcome keeps
// only validated declared payloads, native errors and actual accounting separate
// from host approval. Invalid payloads have nil Outcome and nonnil ValueError;
// raw recovery results remain in privileged assignment history and stage reports.
// Physical settlement must include exact source tasks/accounting/routes/policies/
// repairs/pings, not future whole-root stages. This type implements no runtime.
type PipelineDependencyInput struct {
	WorkID, StageID, EdgeID, AssignmentID, AgentID, TaskID, OutputID, EvidenceID string
	Epoch, GraphRevision, OutputRevision, EvidenceRevision                       uint64
	State                                                                        PipelineDependencyState
	HostAccepted, PhysicallySettled                                              bool
	ValueError                                                                   error // Invalid payload is absent from Outcome; raw native history remains privileged.
	Outcome                                                                      *Outcome
}

// PipelineTransformInput contains copied root input and the declared ordered
// subset of dependencies. An omitted root is nil. Error/partial entries are
// labeled and filtered by the explicit join policy; they never become success.
type PipelineTransformInput struct {
	Root         *PipelineValue
	Dependencies []PipelineDependencyInput
}

type PipelineTransformMode string

const (
	PipelineIdentity  PipelineTransformMode = "identity"
	PipelineTransform PipelineTransformMode = "callback"
)

// PipelineTransformSource selects one declared dependency edge and its expected
// source type. Sources follow the stage's Dependencies order; completion order
// cannot reorder inputs. Nonselected data is not passed to the transform.
type PipelineTransformSource struct {
	EdgeID string
	Kind   PipelineValueKind
}

// PipelineInputTransform is explicit even at root stages. Identity selects
// exactly one root or dependency value and keeps the identical contract. Callback
// transforms require Apply and finite graph callback limits. Callbacks must be
// pure, context-aware and concurrency-safe; closures remain host-owned. They are
// never invoked by compilation or automatically replayed after an uncertain
// effect. Actual once claims, validation and commits belong to W1/C3 at runtime.
type PipelineInputTransform struct {
	Mode        PipelineTransformMode
	IncludeRoot bool
	Sources     []PipelineTransformSource
	Output      PipelineValueContract
	Apply       func(context.Context, PipelineTransformInput) (PipelineValue, error)
}

// PipelineEdgeCondition describes permitted native outcomes after explicit host
// acceptance and exact source physical settlement. It never grants work status.
type PipelineEdgeCondition uint8

const (
	PipelineEdgeSuccess PipelineEdgeCondition = 1 << iota
	PipelineEdgeFailure
	PipelineEdgeCancellation
	PipelineEdgeSettled = PipelineEdgeSuccess | PipelineEdgeFailure | PipelineEdgeCancellation
)

type PipelineEdge struct {
	ID, From, To string
	Kind         PipelineValueKind
	Condition    PipelineEdgeCondition
}

type PipelineBranchMode string

const (
	PipelineBranchTerminal PipelineBranchMode = "terminal"
	PipelineBranchAll      PipelineBranchMode = "all"
	PipelineBranchSelect   PipelineBranchMode = "select"
)

type PipelineEmptyPolicy string

const (
	PipelineEmptyReject PipelineEmptyPolicy = "reject"
	PipelineEmptyAllow  PipelineEmptyPolicy = "allow"
)

// PipelineUnsatisfiedPolicy declares a host lifecycle choice, never success.
// Waiting always retains the original root deadline.
type PipelineUnsatisfiedPolicy string

const (
	PipelineWaitDeadline PipelineUnsatisfiedPolicy = "wait_deadline"
	PipelineCancelStage  PipelineUnsatisfiedPolicy = "cancel_stage"
	PipelineCancelWork   PipelineUnsatisfiedPolicy = "cancel_work"
)

type PipelineBranchInput struct {
	Source   PipelineDependencyInput
	Outgoing []PipelineEdge
}

// PipelineBranchPolicy explicitly selects all outgoing edges or a bounded subset
// of their IDs. Terminal is required for leaves. Only Select uses MaxSelected,
// Empty, OnError and Select; other modes reject those contradictory fields.
// Runtime selection must be once-claimed and committed against exact evidence.
type PipelineBranchPolicy struct {
	Mode        PipelineBranchMode
	MaxSelected int
	Empty       PipelineEmptyPolicy
	OnError     PipelineUnsatisfiedPolicy
	Select      func(context.Context, PipelineBranchInput) ([]string, error)
}

type PipelineJoinMode string

const (
	PipelineAllSuccessful PipelineJoinMode = "all_successful"
	PipelineAllSettled    PipelineJoinMode = "all_settled"
	PipelinePartial       PipelineJoinMode = "partial"
)

type PipelineUnselectedPolicy string

const (
	PipelineUnselectedExclude     PipelineUnselectedPolicy = "exclude"
	PipelineUnselectedUnsatisfied PipelineUnselectedPolicy = "unsatisfied"
	PipelineUnselectedInclude     PipelineUnselectedPolicy = "include_skipped"
)

type PipelineFailurePolicy string

const (
	PipelineFailureWait   PipelineFailurePolicy = "wait"
	PipelineFailureCancel PipelineFailurePolicy = "cancel_pending"
)

type PipelinePartialDataPolicy string

const (
	PipelinePartialDataOmit    PipelinePartialDataPolicy = "omit"
	PipelinePartialDataInclude PipelinePartialDataPolicy = "include"
)

type PipelineUnusedBranchPolicy string

const (
	PipelineUnusedCancel PipelineUnusedBranchPolicy = "cancel"
	PipelineUnusedSettle PipelineUnusedBranchPolicy = "settle"
)

type PipelineJoinInput struct {
	Dependencies []PipelineDependencyInput
}

// PipelineJoinPolicy is required for every nonroot stage. AllSuccessful consumes
// only host-accepted successful physically settled inputs. AllSettled waits for
// every selected input and preserves labeled failure/cancel/skipped descriptors.
// Partial uses exactly one finite MinimumSuccessful threshold or Required edge
// set and a Go Select callback. Runtime must freeze that exact consumed set once;
// late outputs remain history and cannot rewrite it. Unused explicitly cancels
// remaining branches or lets them settle; final root settlement still waits for
// all accepted actual tasks/accounting. No join mode finalizes authoritative work.
type PipelineJoinPolicy struct {
	Mode              PipelineJoinMode
	Unselected        PipelineUnselectedPolicy
	Failure           PipelineFailurePolicy
	PartialData       PipelinePartialDataPolicy
	Empty             PipelineEmptyPolicy
	Unsatisfied       PipelineUnsatisfiedPolicy
	MinimumSuccessful int
	Required          []string
	Unused            PipelineUnusedBranchPolicy
	Select            func(context.Context, PipelineJoinInput) ([]string, error)
}

// PipelineStage has graph identity distinct from its stable participant alias.
// Different IDs may share an alias; actual W1 responsibility slots/opaque task
// authority are allocated only during later admission. Dependencies lists incoming
// edge IDs in transform/evidence order. All declarations are validated, including
// branches that a future selector may not choose. A root uses IncludeRoot=true
// and no Join; every nonroot has an explicit Join.
type PipelineStage struct {
	ID, Participant, Responsibility string
	Dependencies                    []string
	Input                           PipelineInputTransform
	Output                          PipelineValueContract
	Branch                          PipelineBranchPolicy
	Join                            *PipelineJoinPolicy
}

// PipelineGraphLimits bounds static descriptors and prospective per-root causal
// records/callbacks. Zero fields use finite defaults; negative fields reject.
// MaxHistory is the per-root runtime history budget, including reserved terminal
// recovery. It must meet RecordCapacity's compiler admission floor; optional W3
// generations can require more and may exhaust the configured budget. Compilation
// reserves no runtime capacity or native permit; common admission does so.
type PipelineGraphLimits struct {
	MaxStages, MaxEdges, MaxDepth, MaxFanOut, MaxIDBytes, MaxResponsibilityBytes int
	MaxValueBytes, MaxSchemaBytes, MaxSchemaDepth, MaxDescriptorBytes            int
	MaxHistory, MaxAttempts, MaxWorkers                                          int
	CallbackTimeout                                                              time.Duration
}

// PipelineGraph is a fixed finite DAG. CompilePipelineGraph validates/copies it
// without callbacks, work, agents, channel IO or readiness checks. Callers must
// not mutate input concurrently with compilation. Returned compiled graphs and
// their independent descriptor snapshots may be shared across goroutines.
type PipelineGraph struct {
	Input  PipelineValueContract
	Stages []PipelineStage
	Edges  []PipelineEdge
	Limits PipelineGraphLimits
}

// CompiledPipelineGraph contains immutable static declarations only. It has no
// status, lease, accounting, execution queue or stage eligibility state. Later
// graph execution must refine the existing W1/C3/W3/W2 owners in one root WorkID.
type CompiledPipelineGraph struct {
	graph    PipelineGraph
	order    []int
	incoming [][]int
	outgoing [][]int
	inputs   []*outputValidator
	outputs  []*outputValidator
	root     *outputValidator
	records  int
}
