# Typed data pipelines

`github.com/dkropachev/universal-ai-sdk/data` provides typed, guarded datasets.
One pipeline definition serves many keyed instances. A scoped access handle
produces ordinary `[]agents.Tool`, exact tool names, and prompt instructions.
Neither `agents.AgentConfig` nor `agents.Tool` needs additional fields.

See the [offline example index](../examples/data/README.md),
[public types](../data/types.go), [cost types](../data/rebuild_cost.go), and [package implementation](../data/).

## Lifecycle and identity

1. Create `NewMemoryStore(StoreOptions{})`, or on Linux call
   `OpenFileStore(ctx, absoluteDirectory, StoreOptions{})`.
2. Call `New(Options{Store: store, Namespace: "engineering"})`.
3. Register `Define[K,T](catalog, PipelineSpec[K,T]{...})` before `catalog.Start(ctx)`.
4. Select an instance with `pipeline.For(key)`. This validates and copies the key
   through its codec, without creating stored data or starting work.
5. Use host methods or `instance.OpenAccess(ctx, AccessOptions{Role: ...})`.
6. Close access handles, maintenance handles, pins, and read views. Close the
   catalog before the caller-owned store.

Construction and registration perform no model work. Callback-only pipelines
need no backend. Managed profiles compile into ordinary SDK configurations at
startup; their agent instances are created lazily for independent jobs. Catalog
startup's context controls initialization; `Close` owns background cancellation
and joins workers. User callbacks and backends must honor their contexts.
Submission, revision, approval, and refresh recheck admission after host callbacks
and source capture. If shutdown wins before the commit, they return `ErrClosed`;
queued work committed before shutdown remains owned and can be interrupted.

An instance's identity is `(Namespace, PipelineID, canonical DataKey)`. Key
punctuation has no authorization meaning. `Address()` returns this identity.
Pipeline IDs and revisions must be nonempty. Contract and codec IDs include a
version, for example `pr-decision/v1` and `repo-pr/v1`. Change the pipeline or
input revision whenever output-affecting behavior changes. Incompatible key,
record-schema, or pipeline-scope redefinitions return `ErrContractMismatch`.
Pending work cannot publish through an obsolete pipeline definition.

`PipelineSpec` contains `ID`, `Name`, `Description`, `Revision`, `Key`,
`Contract`, `Scope`, `Mode`, `Inputs`, one required `Guard`, optional `Resolver`,
`Roles`, `Concurrency`, `Retention`, and `Limits`. Default storage mode is
`Durable`; default concurrency policy is `Revalidate`.

## Contracts, records, and scope

`StringKey()` accepts nonempty strings. `JSONKey[K](id, validate)` encodes typed
keys with stable JSON object ordering and an optional typed validator.
`JSONContract[T](id, schema, validate)` requires an explicit, valid,
self-contained JSON Schema. External schema retrieval is disabled. Both encode
and decode validate the schema and optional typed validator. Tools, upstream
captures, and managed workers use the contract wire encoding for custom codecs. Registration
freezes and validates the wire schema, including custom `Contract` codecs.

A `Record[T]` contains:

| Field | Meaning |
|---|---|
| `ID`, `Revision` | Host-assigned stable identity and revision |
| `Key` | Unique short name within the instance |
| `Title`, `Context` | Short title and full supporting context |
| `Value` | Contract-validated payload |
| `Scope` | Exact labels and repository-relative directory paths |
| `Sources` | URI, revision, location, and quote claims |

To rename a record, set `Change.Key` to its old key and `Change.Record.Key` to
its new key. The host preserves its ID and increments its revision. Updates and
deletes require the exact `ExpectedRevision`; creates use zero. Caller-supplied
IDs cannot create records or replace an existing record's identity.

Pipeline scope is inherited by records. Role, binding, and query scopes narrow
that scope. Labels match exactly; normalized paths respect directory boundaries
(`src/a` does not include `src/ab`). Records with unrestricted paths cannot be
read through a path-restricted binding. An out-of-scope get returns
`ErrNotFound`. Source references submitted by contributors remain claims for the
guard to assess; captured revisions separately retain host provenance.

## Immutable reads and freshness

Host methods:

```go
instance.Acquire(ctx, data.AcquireOptions{Sources: selection, Freshness: data.RequireCurrent})
instance.OpenSnapshot(ctx, snapshotID)
view.Snapshot()
view.Get(ctx, "record-key")
view.List(ctx, data.Query{Scope: scope, Search: "text", Limit: 20, Cursor: cursor})
view.Export(ctx, query, func(record data.Record[Payload]) error { /* consume */; return nil })
view.Close()
```

A `ReadView` always represents one immutable snapshot. `SnapshotInfo` exposes
ID, address, revision, creation time, exact source manifest, build key, and
refresh status, and optional measured rebuild cost. `List` returns `Page[RecordSummary]`; summaries contain ID,
revision, key, title, and scope. `Search` matches key, title, and context,
case-insensitively. Host `Export` streams complete matching records; tool export
is additionally byte-bounded.

| Freshness | Behavior |
|---|---|
| `RequireCurrent` (default) | Capture sources and wait for the matching accepted build; fail if it fails |
| `AllowStale` | Start refresh, allow an existing accepted snapshot, expose its actual manifest/status |
| `CachedOnly` | Start no capture, ingestion, or model work; an explicit source selection without a cached head returns `ErrNotFound` |

`SourceSelection` maps binding IDs to `SourceSelector{Ref: ...}` or an exact
captured `Revision`. They are mutually exclusive. Exact revisions must remain
available in the store; metadata-only evidence cannot supply omitted bytes.
File and HTTP sources do not accept mutable refs. Git sources accept refs and
record the exact commit identity.

Pagination cursors bind the snapshot, query, and restrictions. They are
integrity-protected and expire after five minutes. A continued paginated read
keeps its original snapshot in every access consistency mode. Cursor-only pins
have a fixed expiration and do not renew indefinitely. `ErrCursorExpired`
identifies an expired or unavailable cursor; changing its query is forbidden.

`catalog.List(ctx, InstanceQuery{PipelineID, Scope, Limit, Cursor})` returns
instance addresses, names, descriptions, scopes, and current snapshots.

## Roles and tools

Configure named roles in `PipelineSpec.Roles`. Helpers return independent policies:

| Policy | Operations | Default writes |
|---|---|---|
| `ReaderPolicy()` | List, get, search, export | None |
| `ContributorPolicy()` | Propose, status, revise | Create; require source claims |
| `EditorPolicy()` | All seven | Create, update, delete |

`AccessPolicy` contains `Operations`, `Scope`, and `Writes`.
`WritePolicy` has `AllowCreate`, `AllowUpdate`, `AllowDelete`, `RequireSources`.
A host can customize these fields, including write-only update roles.

```go
access, err := instance.OpenAccess(ctx, data.AccessOptions{
    Role: "editor", Principal: "review-workflow",
    ToolPrefix: "pr_decisions", Consistency: data.ReadYourWrites,
})
// Handle err and defer access.Close().
config := agents.AgentConfig{Provider: agents.Codex, Tools: access.Tools()}
propose, err := access.Tool(data.OpPropose)
prompt := fmt.Sprintf("Use %s to propose decisions.\n%s", propose.Name, access.Instructions())
```

`ToolNames()` exactly matches `Tools()` in stable operation order.
`Tool(operation)` returns `ErrForbidden` for an unavailable operation. Returned
schemas and definitions are independent copies. Names must match the SDK's
`^[a-zA-Z][a-zA-Z0-9_]{0,63}$` rule. The default prefix is `data`; use distinct
prefixes for overlapping tools installed on one agent. The SDK rejects duplicate
names at agent construction.

| Operation | Suffix | JSON arguments |
|---|---|---|
| `OpList` | `list` | `scope`, `limit`, `cursor` (optional) |
| `OpGet` | `get` | `key` |
| `OpSearch` | `search` | `search`, `scope`, `limit`, `cursor` |
| `OpExport` | `export` | `scope`, `search` |
| `OpPropose` | `propose` | `request_key`, `changes` |
| `OpProposalStatus` | `proposal_status` | `proposal_id` |
| `OpReviseProposal` | `revise_proposal` | `proposal_id`, `expected_revision`, `request_key`, `changes` |

Direct invocation of returned handlers performs the same schema, access,
revision, and byte-limit checks. Arguments cannot select another instance,
elevate the role, stamp origin, approve a conflict, or publish directly.
Handlers stamp base snapshot, binding authority, and host principal. Write-only
bindings see their own proposal status and permitted guard feedback. Broader
proposal inspection requires record-read authority and matching scope.

Example propose wire arguments (replace `value` with your contract's payload):

```json
{"request_key":"review-1","changes":[{"kind":"put","key":"tests","expected_revision":1,"record":{"key":"tests","title":"Test policy","context":"Run tests before publishing.","value":{"text":"go test ./..."},"sources":[{"uri":"https://example.invalid/review","revision":"1"}]}}]}
```

Example receipt and status call:

```json
{"id":"host-generated-proposal-id","revision":1}
```

```json
{"proposal_id":"host-generated-proposal-id"}
```

Tool names, schemas, and instructions are fixed before agent startup. Context
injection and output interception adapters are outside v1.

## Access consistency

`AccessOptions` includes `Role`, `Scope`, `Principal`, `ToolPrefix`, `Sources`,
`Freshness`, and `Consistency`.

| Consistency | Behavior |
|---|---|
| `Pinned` (default) | Keep the initial snapshot until host `Advance` |
| `ReadYourWrites` | Advance to the actual publication snapshot of the binding's own proposal |
| `Latest` | Sample the accepted head for each new read |

Rebased publications include concurrent accepted commits. `access.Acquire(ctx)`
returns a new caller-owned scoped read view. `access.Advance(ctx, options)`
explicitly acquires and pins a new snapshot. Access checks can schedule refresh
through `OnAccess`; consistency still governs which accepted snapshot is read.
`Advance` also moves maintenance interest to the new source selection.
Closing access stops new calls and releases its views and maintenance interest.
Already admitted proposals continue; cancellation is explicit.

## Proposals, guards, resolvers, and approval

`Submit(ctx, Proposal[T]{RequestKey, Base, Changes})` returns a durable
`Submission{ID, Revision, RunID}` immediately after admission. The guard runs
outside the submitting tool call. `Proposal`, `WaitProposal`, `ReviseProposal`,
and `CancelProposal` provide host control. Revisions replace the entire proposed
change set and require the expected proposal revision and a new request key.
Identical retries return the retained receipt; reusing a request key with
changed content returns `ErrConflict`.

A proposal contains `Put`, `Delete`, or `RetractSource` changes. Retraction names
an exact `SourceRevisionID`; removing one support leaves a record supported by
other sources intact. Every accepted proposal publishes all changes atomically.

Statuses: `Queued`, `Reviewing`, `ChangesRequested`, `Conflicted`, `Rejected`,
`Published`, `Cancelled`, `Failed`, `Interrupted`. `ProposalState[T]` includes
submission, typed proposal, status, decision, publication snapshot, timestamps,
and safe failure code. After optional proposal-body history expires,
`HistoryPruned` marks a retained decision receipt whose proposal body is omitted.
Wait returns at a terminal review outcome, including a
repair request or unresolved conflict.

`Guard[K,T].Review` (or `GuardFunc`) receives the typed key and proposal, exact
immutable review view, host-stamped `Origin`, and valid override grants. It
returns `Accept`, `Reject`, `RequestChanges`, or `ReportConflict` with a reason,
indexed repair requests, or stable conflict IDs and record IDs/revisions.

An optional `Resolver`/`ResolverFunc` can return `KeepExisting`, `UseProposed`,
`ReplaceProposal`, or `Unresolved`. A replacement is schema- and authority-checked
and reviewed again. Resolver authority comes from host configuration.

`Approve(ctx, Approval{RequestKey, ProposalID, ProposalRevision, Conflicts,
Actor, Reason, ExpiresAt})` is host-only. It creates an `OverrideGrant` with a
generated ID and exact proposal digest. Each `ConflictRef` must match a reported
conflict and its record revisions. Expired grants, changed conflicting records,
or newly reported conflicts need new resolution. Approval never bypasses
contract, scope, source, or concurrency checks.

Review starts against the proposal's base. Publication compares the relevant
accepted head again. `Revalidate` reviews against changed state within the
configured bound; `RejectStale` reports a conflict. Record revision checks remain
mandatory during revalidation. There is no silent last-writer-wins behavior.

## Inputs and captured provenance

An `Input[K,T]` contains `ID`, `Revision`, `Sources`, `Ingest`, and `Triggers`.
`SourceResolver[K]` returns ordered `SourceBinding{ID, Source}` values for the
key and selection. `Source.Capture` receives the selector, previous capture, and
byte limit. Captures record source identity, content digest, exact bytes, media
type, safe URI, capture time, origin metadata, explicit absence, and optional
upstream snapshot identity. IDs are generated from host-captured content.

Built-in sources:

| Constructor | Options |
|---|---|
| `FileSource` | Absolute `Path`, optional `MediaType` |
| `GitFileSource` | Absolute `Directory`, repository-relative `Path`, default `Ref` |
| `HTTPSource` | `URL`, required caller-owned `Client`, `Headers`, optional `MediaType` |
| `PipelineSource(instance, acquireOptions)` | Canonical upstream records, contract/schema, and exact snapshot |

HTTP credentials remain in host configuration; URIs exclude userinfo, query,
and fragment. Capture errors and events exclude credentials and source content.
An absent file, absent Git tree entry, or HTTP 404/410 is an explicit absence;
other capture failures fail freshness checks.

`Ingestor`/`IngestorFunc` receives key, captured sources, immutable current view,
previous manifest, and optional repair decision. Its output describes a complete
replacement of the selected inputs' contributions. The host reconciles removed
support and adds captured provenance before guard review. Contributions from
unselected inputs and independent supporting sources survive refresh. Input
ownership is tracked separately from source claims, including when several
inputs share an identical captured revision.

Build identity includes address, exact ordered manifest, pipeline/input
revisions, codec/contract IDs, and accepted override state. Identical builds
share work across processes. Distinct manifests retain distinct snapshots.
Desired generations prevent late builds from moving a selector backward.
Pipeline sources pin exact upstream snapshots in the same store; nested capture
rejects dependency cycles. Retention preserves exact upstream evidence.

`AgentIngestor[K,T](AgentSpec{Config: ...})` and `AgentGuard[K,T](...)` compile
generated typed proposal/decision schemas. An incompatible caller output schema
fails explicitly. Set backend, accounting, concurrency, prices, and spending
limits through `Options.Agents`, whose `Agents` map must be empty. Independent
jobs use fresh SDK conversations. SDK provider support for native schemas still
applies; an unsupported provider/setup is an error, without prompt emulation.

External contributors use access tools and need no managed ingestion worker.

## Refresh and maintenance

`Refresh(ctx, RefreshOptions{Sources, InputIDs, RequestKey, Force})` resolves and
captures sources, then returns a durable run handle. Capture and condition
callbacks use the caller's context and active-run deadline. Model/ingestion work
continues under the catalog after admission. `Force` intentionally creates a new
build. `Run.ID`, `Run.Status`, and `Run.Wait` expose durable outcomes.

`Maintain(ctx, selection)` creates explicit background interest until
`Maintenance.Close`; access handles also maintain interest. `TriggerPolicy`
contains `OnAccess`, `PollEvery`, `WatchFiles`, `Every`, and `Condition`.
Conditions run outside store locks and receive key, event, previous manifest,
current captured manifest when available, and last successful run time.

Events distinguish access, source change, poll, interval, upstream publication,
and host signal. `Notify(ctx, TriggerEvent{ID, Kind, Payload})` supplies an
idempotent host signal. Native watches use fsnotify v1.8.0, watch directories to
observe replacement, and trigger recapture. Overflow triggers rescan; polling
reconciles missed events. A watched input without an explicit poll interval
reconciles every thirty seconds. Timers, watches, and upstream checks run only
while an interest exists. Filesystem events are never treated as content hashes.

An upstream publication is attempted when its new head is observed. If capture
or admission fails, configure polling, issue an explicit `Refresh`/`Notify`, or
wait for a later publication to try again; the upstream event has no automatic
retry guarantee.

## Retention and limits

Storage modes:

| Mode | Meaning |
|---|---|
| `Durable` | Accepted current data is primary state, retained independently of source availability |
| `Cache` | Unreferenced derived data may expire and rebuild |
| `Ephemeral` | Eligible for collection after active references end |

Call `catalog.Collect(ctx)` to collect eligible history. The returned
`RetentionReport` counts snapshots, sources, proposals, runs, and reclaimed
logical bytes. `view.Pin(ctx, "release evidence")` creates a named renewable pin;
close it explicitly. Active reads, pending work, durable heads, and evidence
closure are protected. Crashed-process pins expire with their leases.

A nil retention policy selects these defaults:

| Setting | Default |
|---|---|
| Superseded snapshots | Keep five; seven-day idle expiry; LRU |
| Captured source evidence | Retain content; unreferenced TTL seven days |
| Rejected proposal history | Seven days |
| Run details | Fourteen days |
| Unreferenced decisions | Ninety days |
| Referenced decisions/approvals | Survive with retained snapshots |
| Pin lease / renewal | Sixty / twenty seconds |
| Per-pipeline budget | 512 MiB; reject growth when protected state exhausts it |

An explicit `RetentionPolicy` replaces defaults. Zero age/idle/history/source
TTLs disable their corresponding expiry. Pin lease and renewal must be positive,
with renewal shorter than lease. `SnapshotRetention` has `KeepLast`, `MaxAge`,
`IdleTTL`, `Thinning`, `Eviction` (`LeastRecentlyUsed`, `OldestFirst`, or
`CheapestToRebuild`), `CostUnit`, and optional `Rank`
callback. Ranking runs outside locks and protection is rechecked before deletion.
`SourceRetention` selects `CapturedEvidence` or `ReferenceMetadata`; the latter
can omit source bytes while preserving provenance and marks `ContentOmitted`.
`HistoryRetention`, `PinPolicy`, and `RetentionBudget` control history, leases,
and `MaxBytes`/`OnFull`. Protected data is never silently evicted.

Lifecycle archival is also opt-in. The host translates an observed external
transition to an exact instance; the SDK does not query GitHub, interpret a key as
a branch name, or infer closure from workflow state:

```go
policy.Lifecycle = data.LifecycleArchival{
    Revision: "repository-events/v1",
    MaxEvents: 4096,
    Grace: map[data.LifecycleKind]time.Duration{
        data.PRClosed:          24 * time.Hour,
        data.BranchDeleted:     7 * 24 * time.Hour,
        data.WorkflowCompleted: time.Hour,
        data.ReleaseRetired:    30 * 24 * time.Hour,
    },
}
// Set policy on PipelineSpec.Retention before Define, then Start the catalog.
instance, err := pipeline.For("pull-request-42")
if err != nil { return err }
err = instance.RecordLifecycle(ctx, data.LifecycleEvent{
    ID: "github-delivery-unique-id",
    Sequence: 17,
    PolicyRevision: "repository-events/v1",
    Kind: data.PRClosed,
    OccurredAt: closedAt,
})
```

Set `policy.Lifecycle = data.LifecycleArchival{}` to disable lifecycle archival.
An empty `Grace` requires an empty `Revision` and zero `MaxEvents`; retaining
either field while clearing `Grace` returns `ErrInvalidConfig`. Enabled policies
require a nonempty `Revision`, positive `MaxEvents`, and nonnegative grace
durations; zero grace is immediate. Unsupported kinds are rejected. A key's event
stream spans all four kinds and is scoped to its exact namespace, pipeline, and canonical
data key. The host assigns a positive `Sequence` in authoritative transition
order, independent of delivery order and timestamps. An event ID identifies one
immutable payload. An exact retry, including an equivalent timestamp in another
time zone, succeeds without changing state. Reusing an ID with different content,
or a sequence with a different ID, returns `ErrConflict`. Lower sequences are
receipted but do not replace the latest event. The same ID and sequence can be
used independently for another exact key.

The latest event makes optional snapshots, terminal proposal/run details, and
unreferenced decisions eligible at `OccurredAt + grace`, including equality.
`OccurredAt` is normalized to UTC before validation; the resulting nonzero
UTC timestamp must be in years 1 through 9999. Future timestamps delay
eligibility; a late delivery can already be eligible.
No timestamp subtraction into a limited-duration counter is used for eligibility.
Set `Reactivate: true` on a new higher-sequence event to cancel lifecycle
eligibility, for example when a PR reopens or a branch is recreated. Reactivation
does not restore collected history. A later closing event starts its own grace
period. Ordinary age, idle, count, ephemeral, and budget rules remain independent;
grace or reactivation does not suspend those rules. New reads and writes do not
implicitly reactivate the host event stream.

Re-registering a policy applies its current grace settings transactionally. If
`Revision` changes, previous events become inapplicable until a new event with
the current revision and a higher sequence arrives. A persisted transition epoch
prevents an A → B → A revision rollback, or disabling and re-enabling the same
revision, from reviving a previous closing event. Exact retries cannot retag the
current event into a later transition. Exhausting the transition counter returns
`ErrLimit` and leaves the prior policy intact. New events for another revision
return `ErrStale`; exact retries of previously accepted events still
succeed. Changing grace settings without changing the revision reinterprets the
latest event under those settings. Use a new revision when that reinterpretation
is not intended. Disabling archival makes all old events inapplicable.

Receipts persist across collection and process/store restarts, so retry identity
and sequence conflicts remain detectable. `MaxEvents` bounds the lifetime receipt
count for each exact key, including out-of-order events and prior policy revisions.
Receipts also count toward pipeline and store byte/transaction limits. A new event
that exceeds any limit returns `ErrLimit` and commits no event, version change, or
deletion. Exact retries still succeed at the receipt bound. Provision receipt
capacity for reopening and future transitions; to raise the bound, re-register
with a larger `MaxEvents` (and a new revision if old closure should stop applying).
No automatic receipt expiry resets the host's ordering or idempotency contract.
File-store `ErrCommitUncertain` has the same retry semantics as other mutations:
retry the identical event to establish its durable outcome.

Archival eligibility grants no additional deletion authority. Current `Durable`
primary heads, active reads and unexpired crashed-process leases, pending work,
exact upstream evidence, and supporting decisions/approvals retain their existing
protections. `instance.PinSnapshot(ctx, snapshotID, "release-audit")` adds a durable
pin for an existing snapshot of that exact instance; it and its evidence survive
catalog closure, owner exit, and file-store reopening without lease renewal.
The name is scoped to the exact instance. Repeating the same name/snapshot is
idempotent; rebinding it returns `ErrConflict`; a foreign or absent snapshot
returns `ErrNotFound`. Only `instance.UnpinSnapshot(ctx, "release-audit")` releases
it, and releasing an absent name succeeds. Durable pin metadata is charged to the
pipeline/store budget and admission fails atomically when it cannot fit.

Collection recomputes lifecycle eligibility and all protections inside its deletion
transaction, including a reopen or pin added while ranking ran. Archival overrides
optional snapshot count floors and thinning preferences. Budget enforcement in
collection, admission, publication, and terminal bookkeeping puts archived optional
snapshots before other optional snapshots across all keys in the pipeline;
thinning and configured rank/cost order apply within each snapshot tier. Terminal
proposal/run details and unreferenced decisions retain their lifecycle eligibility
and protection checks. Collection processes them after snapshots; their archival
eligibility does not promise priority over snapshots during budget enforcement.
Lifecycle and durable-pin changes invalidate completed custom rank plans. Terminal completion, cancellation,
and shutdown continue to use intrinsic fallback without invoking host rank
callbacks when a plan no longer applies. Protected-budget exhaustion rejects
growth and rolls back attempted evictions.

History thinning is opt-in:

```go
policy.Snapshots.Thinning = data.HistoryThinning{
    Recent:   48 * time.Hour,
    Interval: 7 * 24 * time.Hour,
}
```

Thinning uses each immutable snapshot's persisted `CreatedAt`, not its last
access, publication revision, or rebuild observation. Each collection or budget
transaction samples the current clock once for selection. Snapshots at or after
`now - Recent` are dense, including equality and future timestamps. Older
snapshots are grouped separately for each exact namespace, pipeline, and data
key. Fixed UTC intervals start at `0001-01-01T00:00:00Z`, the anchor used by Go's
`time.Time.Truncate`; each bucket includes its start and excludes its end. This
anchor also defines non-day intervals and dates before the Unix epoch without
nanosecond timestamp overflow. In each bucket the greatest `CreatedAt` wins;
equal timestamps choose the lexically smallest snapshot ID. Time zones do not
change the selection. All snapshots participate, including protected and dense
ones: a protected representative does not require an additional optional copy.
Fixed buckets and immutable tie-breakers make collection reproducible after
reopening the same store and idempotent while the policy, time eligibility, and
stored membership stay unchanged.

The zero `HistoryThinning` disables thinning. `Interval` must be positive when
`Recent` is nonzero; negative durations are invalid. `Recent: 0` with a positive
interval selects sparse older history without a recent window. With thinning
enabled, `KeepLast` is a minimum history count, not a cap: dense snapshots and
interval representatives can retain more. As before, protected current heads
do not consume that count, while other protected history does. Above this floor,
collection removes optional nonrepresentatives in the configured eviction order.
`MaxAge` and `IdleTTL` remain independent expiry rules and can remove optional
representatives or dense snapshots below the count floor. `Ephemeral` mode
still collects optional history when references end.

A byte budget can evict every optional snapshot, including dense history and
representatives. Collection and admission/publication/terminal budget enforcement
evict archived optional history first. Within each lifecycle tier they evict
nonrepresentatives first, then dense snapshots and representatives; within
each group the configured eviction order applies across the whole pipeline,
including different keys. Collection and ordinary admission/publication can use
an applicable custom rank with any eviction mode. Terminal bookkeeping uses a
completed custom plan only with `CheapestToRebuild`; otherwise it uses the
built-in oldest-first or LRU order without invoking callbacks.
Thinning preferences are recomputed from the current transaction state even when
a completed custom rank plan is available. Collection also discards precomputed
custom ranks after a policy, definition, or eligible-membership change. Explicit
pins, unexpired crashed-owner leases, pending work, durable heads, exact upstream
dependencies, and supporting sources, decisions and approvals keep their existing
protections regardless of representative selection. Current protection and heads
are checked in the deletion transaction. If protected state exhausts the byte
budget, growth still fails with `ErrLimit`; thinning does not relax that limit.

Cost-aware eviction is opt-in and applies to the same eligible history and
budget candidates as the other policies. For example, with all the other
retention settings supplied as usual:

```go
policy.Snapshots.Eviction = data.CheapestToRebuild
policy.Snapshots.CostUnit = data.SDKReportedUSD // or CallbackNanoseconds / SDKEstimatedUSD
// After a successful Refresh, inspect a ReadView's immutable snapshot:
info := view.Snapshot()
score, err := data.ScoreRebuildCost(info.RebuildCost, policy.Snapshots.CostUnit)
```

The SDK automatically persists `SnapshotInfo.RebuildCost` at publication. Version
`rebuild/v1` records actual elapsed nanoseconds for source selection, capture,
ingestion, trigger conditions, guard review, and resolver callbacks, captured content byte counts,
and numeric SDK accounting from managed ingestors and guards. Repairs and review
revalidation attempts accumulate their executed work once. The observation
identifies the pipeline revision, input revision digest, exact source manifest
digest, build key, build base, and observation time. A cache hit keeps the
original observation; it does not publish a complete zero-cost replacement.
Host-only publications, selected-input refreshes, exact captured-revision reuse,
and legacy snapshots have partial or unknown rebuild coverage.

This measures the callbacks of the recorded build, including waiting inside
those callbacks. It is a historical observation, not a clean-room forecast:
base reconstruction, independently executed upstream builds, orchestration,
storage I/O, and host work outside these callbacks are not separately measured.
`FullBuild` means all configured inputs were selected and their sources captured;
it does not assert that a snapshot can be rebuilt without its base or evidence.
Duration measurements vary between executions; the same persisted observation
always produces the same score, including after reopening in another process.

| Unit | Version 1 score input |
|---|---|
| `CallbackNanoseconds` (also the empty default) | Integer sum of measured callback durations |
| `SDKReportedUSD` | Sum of available `Spending.ReportedUSD`, the SDK/provider harness's estimate, **not an invoice** |
| `SDKEstimatedUSD` | Sum of complete `Spending.EstimatedUSD` values and partial `KnownEstimatedUSD` lower bounds, at the recorded SDK tariffs |

Time and money are never converted or combined. Byte counts are diagnostic
inputs and do not imply a monetary price. SDK observations keep reported,
tariff-estimated, and partial tariff values separate, with available token/tool
counters and applied numeric rates. Model identifiers are hashed. Prompts,
source payloads/URLs, credentials, free-form accounting notes, and tariff labels
are not copied into cost diagnostics. Ordinary source evidence storage is
unchanged.

`ScoreRebuildCost` returns the scoring version, selected unit, a copied set of
all inputs, an exact rational numeric string (for example `"3/4"`), and coverage.
Invalid units return `ErrInvalidConfig`; inputs that cannot be represented as
JSON (including non-finite numbers) return `ErrInvalidRecord`.
Known work with missing components is `CostPartial`; no known value, absent
records, or an unrecognized measurement version is `CostUnknown`. Nil monetary
amounts never mean zero. Uninstrumented callbacks have unknown monetary cost,
even when a managed worker reports a complete SDK turn. A partial SDK estimate
retains its known lower bound without presenting that amount as a full price.

The built-in order evicts `CostComplete` before `CostPartial` before
`CostUnknown`, then lower numeric values first within each class, then the
lexically smaller snapshot ID. Thus unknown work is conservatively retained
ahead of measured work. An available explicit `Rank` plan remains the primary rank; cost breaks equal
callback ranks. Ordinary admission/publication and collection evaluate callbacks
outside transactions. Review completion, cancellation, and shutdown never invoke
a rank callback: they consume the most recent completed budget plan from that
catalog's pipeline. Plans are scoped to the exact registered definition/revision,
ranking policy, unit, and snapshot IDs. Redefinition, a different registration,
or an eligible snapshot absent from the plan invalidates its primary order.
Without an applicable plan, terminal bookkeeping uses built-in cost ordering.
Changing host state inside a rank callback does not retroactively update a
completed plan; ordinary admission/publication creates the next plan. A rank
panic cannot escape review recovery or prevent cancellation. The cost policy does not change `KeepLast`,
age/idle eligibility, storage-mode rules, or budget eligibility. Collection
rechecks those rules and current protections inside the deletion transaction;
budget eviction also rechecks protections. Pins and leases, pending work,
durable heads, exact upstream evidence, retained decisions and approvals remain
protected. Protected-budget exhaustion still rejects growth with `ErrLimit`.

Version 1 never transfers measurements between source/build revisions, reprices
old SDK estimates, or changes a score solely because an estimate has aged. The
stored revision digests and `ObservedAt` identify stale historical estimates;
choose the duration or reported dimension if historical tariff valuation is
unsuitable. A new build records its own observations. All records and accounting
metadata count toward existing storage and pipeline budgets. If optional review
measurements cannot fit while preserving an admitted failure receipt, the
existing compact-outcome path can discard the optional observation with the
proposal body. The terminal receipt and request-key behavior survive; an absent
cost observation remains unknown.

The pipeline budget counts serialized retained data and its durable indexes,
including instance heads, selector generations, build and request receipts, source
ownership, and generation-index entries. Shared evidence is charged to each
pipeline that retains it. Definition configuration, process pins, and shared store
bookkeeping are covered by the store budget.
Pending jobs reserve bounded status, receipt, and completion metadata at admission;
mutable timestamps and source-omission metadata are also reserved. Completed
jobs release their unused reservation. Pipeline and store budgets both charge this
capacity. Store accounting also reserves pin-expiry timestamps. Transaction
admission preserves room for the largest document needed to claim pending work
or renew a live pin, alongside the generation manifest. Lease renewal splits a
batch when it exceeds capacity and checks expiry after acquiring storage, so it
cannot revive expired ownership.

Full review decisions also count toward retention and store limits. When feedback
cannot fit, a compact receipt preserves proposal request-key retries. Pending
repair or conflict feedback becomes `Failed` with failure code `retention_budget`.
Cancellation and interruption retain their terminal outcome and existing failure
code. Referenced published decisions and approvals remain protected.

`Limits` defaults (catalog values can be overridden per pipeline):

| Field | Default |
|---|---|
| `MaxPendingRuns`, `MaxPendingProposals` | 128 / 1,024 |
| `MaxRecordBytes`, `MaxProposalBytes` | 256 KiB / 4 MiB |
| `MaxSourceBytes`, `MaxExportBytes` | 16 MiB / 4 MiB |
| `MaxPageSize`, `MaxCursorPins` | 100 / 16 per access |
| `MaxRepairs`, `MaxRevalidations` | Three / three |
| `MaxRunDuration` | Ten minutes |

Zero limit fields inherit defaults; negative fields are invalid.
`StoreOptions.MaxBytes` defaults to 1 GiB; `MaxTransactionBytes` defaults to
64 MiB and counts newly written objects and the generation manifest.

## Storage, recovery, errors, and events

The portable memory store and Linux local file store share transactional state
semantics. The file store uses short shared/exclusive flock transactions,
immutable content objects, generation manifests, and one atomically replaced
root. New objects are synced before root publication; the parent directory is
synced after replacement. No storage lock spans model work, source network I/O,
or a user callback. The directory is private host-owned storage; cooperative
processes share the same lock inode. Supported filesystems are ext4, XFS,
Btrfs, and overlayfs; other filesystem types are rejected. This is separate
from checkpoint storage.

Heads, jobs, decisions, leases, pins, and idempotency receipts are transactional.
Workers have fencing generations and renewable leases. An expired worker cannot
publish; uncertain model work becomes `Interrupted` and is not automatically
replayed. A fresh host refresh/request is an explicit new action. After
`ErrCommitUncertain`, inspect durable status and reconcile the original request
key before retrying. Retrying identical submissions recovers retained receipts.

Errors support `errors.Is`: `ErrInvalidConfig`, `ErrInvalidKey`,
`ErrContractMismatch`, `ErrInvalidRecord`, `ErrNotFound`, `ErrForbidden`,
`ErrConflict`, `ErrStale`, `ErrCursorExpired`, `ErrLimit`, `ErrBusy`, `ErrClosed`,
`ErrInterrupted`, and `ErrCommitUncertain`.

`Options.OnEvent` receives kind, address, run/proposal/snapshot identifiers,
timestamp, and safe failure code. Record content, prompts, and credentials are
excluded. Durable status APIs remain the source of truth. Keep callbacks quick
and concurrency-safe; do not synchronously close the catalog from its callback.

V1 excludes distributed storage, automatic schema migration, workflow-local data
copies, semantic/vector search, and automatic context/output adapters.
Follow-up work: [checkpoint history thinning](https://github.com/dk-code-factory/universal-ai-sdk/issues/154),
and [lifecycle archival](https://github.com/dk-code-factory/universal-ai-sdk/issues/155).
