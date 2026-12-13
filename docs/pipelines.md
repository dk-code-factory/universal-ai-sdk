# Typed pipelines

`collab.NewPipeline` runs a compiled finite DAG through the common collaboration
engine. `collab.RunPipeline` adds a committed work-count cap and absolute elapsed
limit. Both return live ports immediately. Each input owns one WorkID, one W1
aggregate and one W2 activation for its entire graph lifetime. Stages use distinct
assignment slots and epochs; several StageIDs may use the same participant alias.

## Declare and compile

Every stage declares its input transform, output contract and branch policy.
Every nonroot stage also declares a join. Dependencies list **edge IDs in input
order**. Native completion order cannot change that order. A root explicitly
includes the root value in its transform.

```go
text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 4096}
graph, err := agents.CompilePipelineGraph(agents.PipelineGraph{
    Input: text,
    Stages: []agents.PipelineStage{
        {ID: "draft", Participant: "author", Responsibility: "Write a draft",
            Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity,
                IncludeRoot: true, Output: text}, Output: text,
            Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchAll}},
        {ID: "review", Participant: "reviewer", Responsibility: "Review the draft",
            Dependencies: []string{"draft-review"},
            Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity,
                Sources: []agents.PipelineTransformSource{{EdgeID: "draft-review",
                    Kind: agents.PipelineText}}, Output: text}, Output: text,
            Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal},
            Join: &agents.PipelineJoinPolicy{Mode: agents.PipelineAllSuccessful,
                Unselected: agents.PipelineUnselectedExclude,
                Failure: agents.PipelineFailureWait, PartialData: agents.PipelinePartialDataOmit,
                Empty: agents.PipelineEmptyReject, Unsatisfied: agents.PipelineCancelWork}},
    },
    Edges: []agents.PipelineEdge{{ID: "draft-review", From: "draft", To: "review",
        Kind: agents.PipelineText, Condition: agents.PipelineEdgeSuccess}},
})
// Handle err before constructing or attaching a pipeline.
```

Compilation copies all descriptors and plain JSON schema data. It validates every
node, including branches that a selector might leave unused. Missing references,
cycles, incompatible types, contradictory policies and capacity arithmetic reject
before any callback, channel receive, Agent borrow or native work. Zero graph
limits select finite defaults. `Graph()` returns an independent snapshot;
`StageOrder()` returns canonical topological order. Closures remain host-owned and
must be safe to share. Do not mutate a declaration concurrently with compilation.

Structured contracts use the SDK's installed local `OutputSchema` validator and
its supported self-contained schema dialect. The corresponding AgentConfig must
install the same schema **before Start**, even for a presently unreachable stage.
Readiness compares these actual schemas atomically with membership and tool
readiness. Structured evidence comes from genuine validated `Result.Structured`.
Text containing JSON cannot substitute for it. Numeric JSON precision is retained.
Text requires valid UTF-8 and explicit empty-value permission; every produced value
and its complete encoded native prompt must fit the declared finite byte limits.

## Host policy and public ports

```go
input := make(chan agents.PipelineWork)
p, err := collab.NewPipeline(ctx, collab.PipelineOptions{
    Graph: graph, Work: input, StatusPolicy: hostPolicy,
    Collaboration: agents.CollaborationOptions{
        Coordinator: &agents.CoordinatorOptions{Decisions: decisions},
    },
})
// Handle err. Prepare p.Tools(alias) before Start, then p.Attach(alias, agent).
// Alternatively install a generic RoomOperations bridge before Start, then Bind
// and Attach each exact borrowed Agent instance.
```

Implement `hostPolicy(context.Context, agents.PipelineWorkReport,
agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error)` with
application-specific validation. A report with
`Stage != nil` requests a decision about exactly that StageID, AssignmentID, epoch
and OutputID. Return a matching `PipelineStageDecision`. Successful stage acceptance
requires `Accept: true`, `State: PipelineSucceeded`, a successful actual native
outcome and a valid declared output. A host may accept a labeled failure or
cancellation for an appropriate settled-edge policy. Callback dependencies retain
only the validated declared payload; invalid native payloads have `Outcome: nil`
and `ValueError != nil`, while their source/task identity and failed/cancelled state
remain exact. Privileged assignment history and stage reports retain the genuine
raw Outcome/error for recovery. A native answer, completion tool, stop-discussion tool or supervisor
suggestion does not accept a stage or set root status.

Stage decisions and `PipelineStatusDecision.Status` are mutually exclusive. After all
stage dispositions become available the SDK requests one host final policy decision.
The host must inspect the graph evidence and return an authoritative root status.
There is no default success policy. A refused or stale decision retains its finite
history and original deadline. `Core().ProposePipelineStage` permits an explicit,
keyed, revision-checked, bounded policy evaluation of an existing output. Retries
with the same key return the retained receipt; they never rerun the native task or
transform. Host root proposals use the existing common APIs.

`Admissions`, `Outcomes`, `Events`, `WorkStatusResults`, `Done` and `Core` expose
the original common channels/engine. No output is read for the caller and no input
is forwarded through a hidden channel. The caller drains the ports it needs and
owns input/control closure. The SDK owns and closes its output ports once all
actual writers return. `PipelineSnapshot` adds copied graph records, `StageReports`
and exact `RouteTargets` to the unchanged assigned-work view. `Snapshot` retains
raw native recovery history when a bounded
output fills and the common engine stops.

## Dependencies, branches and joins

| Policy | Release condition and retained evidence |
| --- | --- |
| AllSuccessful | Every selected input is explicitly host-accepted successful and physically sealed. Failure waits or cancels pending sources as declared. |
| AllSettled | Every selected input is physically sealed and matches its explicit edge condition. Failure, cancellation, skipped state and partial data remain labeled. |
| Partial | Exactly one declared minimum-success threshold or required edge set becomes available. A Go selector returns a validated consumed subset, frozen once in declared order. |

A branch declares all outgoing edges, a finite Go-selected subset, or terminal
behavior. Selectors have explicit empty/error policies. Join policies specify
unselected exclusion, unsatisfied handling or skipped inclusion; partial-data
inclusion/omission; empty-input behavior; and wait, cancel-stage or cancel-root
handling. Waiting retains the original deadline. Partial joins explicitly choose
whether unused branches cancel or settle. Their late history remains visible and
cannot rewrite consumed evidence. Root physical settlement still drains every
accepted native task and accounting obligation, including cancelled unused work.
Unstarted skipped stages have causal descriptors and no invented native TaskID,
result or charge.

Go transforms receive independent copies of the root and their declared ordered
input subset. They must return a typed value satisfying the target input contract.
They may not use a text JSON fallback to satisfy a structured contract. A failed,
stale, oversized or timed-out transform never starts the target task. Callbacks
must be pure, context-aware and concurrency-safe. They execute outside SDK and
controller locks without holding native execution permits. Finite C3 claims and
worker occupancy remain reserved until actual callback return, including after
cancellation. A lost response, timeout or stale check never automatically replays
a callback. Independently ready callbacks and native branches may overlap.

Each claim binds the actual graph/root input, relevant source and target slot,
epoch, Agent instance, lease, grant and membership plus its exact immutable output,
acceptance, selection, seal and consumed join certificates. Other callbacks and
unused branches settling do not change frozen semantic inputs. Relevant authority,
policy/status, deadline or source changes reject a stale unstarted claim. Final
native acceptance also samples the frozen source/target authority cancellations
through the existing native guard.

## Physical source seal and authority

A source's data becomes available after host acceptance, branch selection and the
settlement of its actual native task/accounting, source-associated C2 routes and
guidance/repairs, C3 validation, W1 policy, W4 physical pings/handlers, W3 effects,
and supervisor native/policy obligations. Future target transforms/tasks and
unrelated siblings do not enter that source drain. Source-writing operations after
the immutable seal reject. Accepted certificates are never rewritten.

C2 `targetStage` is a bounded selector, not authority. Final approval resolves it to
an exact current eligible assignment pointer/epoch and rejects missing, ambiguous
or future targets before physical delivery. Repeated aliases require a StageID
when alias resolution is ambiguous. Same-root/same-alias tasks cannot take another
slot's inbox message. Explicit Go dependency transforms release future stages;
peer routes cannot execute them early.

Optional W3 reassignment uses the existing finite generations, effects and
reconciliation fences. An accepted old task remains historically attributed to its
old epoch. An explicit new host generation requires fresh input validation and
cannot bypass old physical uncertainty; sealed source generations cannot be
reassigned. Optional W4 arms each actual announcement separately and only genuine
accepted explicit reports reset that slot. Automatic output-policy requests do not
reset liveness. Old physical pings remain obligations after logical retirement.

Coordinator/supervisor projections retain the common C5 visibility rules and
sanitized participant errors. Complete pipeline records and host policy diagnostics
are privileged host Snapshot evidence; the stage prompt contains only that stage's
validated typed input, original host Goal, responsibility, explicit host continuation and exact slot identity. All fields count toward the complete prompt byte bound. Supervisor request preparation,
schema retries and prompt-byte accounting reuse the common frozen-view machinery.

## Bounds, accounting and lifetime

`RunPipeline` requires positive `MaxAdmittedWork` and `MaxElapsed`. The count advances
only on committed W1 admissions. Rejected inputs do not count; the SDK seals intake
before receiving a buffered extra item after the cap. Input close/count seal allows
admitted stages, reports, transforms and repairs to progress. The absolute run
clock starts at construction, including nil input and rejected-only streams, and
cancels unfinished work at the original deadline. Repairs and branches do not
reset run or work clocks. Persistent pipelines retain finite common work/history
caps; they are not an unbounded retention service.

`RecordCapacity()` is the compiler's descriptor-based admission floor for
`MaxHistory`, not a worst-case history bound. Other configured limits still apply.
Optional W3 generations retain extra output/join/decision records: a five-stage
chain with selected branches, one-input Partial joins and four generations has a
source-derived lower bound of 95 retained records despite a 94-record compiler
floor. Size `MaxHistory` for the host's recovery policy. Common admission reserves that actual
configured budget, including terminal recovery space. If history runs out, the
engine stops with `ErrWorkLimit`, cancels work and retains terminal recovery;
compilation does not promise that every permitted recovery schedule will fit.

One root activation progresses with `MaxActive: 1` and global/provider concurrency
one. Ready stage tasks use the existing fair queues and controller serialization.
Native attempts, fallback, repairs, pings and supervisor turns use the sole W5
acceptance and workload accounting boundary. Go callback claims consume no native
attempts. A rejected pre-accept claim can refund only proven unused reservations.

The existing workload ledger and spending policies remain the financial owners.
Same-name Agent instances share their named budget while keeping distinct instance
identity. Separate Orchestrators, including a dedicated supervisor's team, retain
separate concurrency and spending domains. Partial/unknown costs stay partial or
unknown. Native children remain observations with the existing accounting scope;
the pipeline does not promise additional native-child concurrency, turns or spending
enforcement.

Close/Stop release borrowed membership after actual writers drain; they do not
close Agents or native conversations. Retain strong Agent references and use
bounded cancel-then-close cleanup in applications. Clean settled/input/count drains
support normal Agent reuse. Destructive accepted native cancellation or overflow
can lose conversation certainty and retain `ErrConversationLost`; no automatic
reopen or replay is attempted. Busy Detach fails without changing membership.
