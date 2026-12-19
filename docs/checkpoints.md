# Explicit collaboration checkpoints

Checkpoints retain a bounded, validated history of collaboration identities,
admitted work, routing and host decisions, metadata/grant descriptions,
replacements, terminal outcomes and accounting references. Capture freezes one
coherent cut of the original runtime owners, including physical execution gates.
Storage and content persistence are separate explicit choices.

The [offline public example](../examples/collaboration/checkpoint/main.go) uses a
cooperative scripted backend, with no credentials, native binary or network:

```sh
go run ./examples/collaboration/checkpoint
go run ./examples/collaboration/checkpoint -content
mkdir -m 700 ./checkpoint-example
go run ./examples/collaboration/checkpoint -dir ./checkpoint-example
```

The default run uses a private temporary directory and deletes it on exit. This
demonstrates the protocol, rather than retained storage across processes. `-dir`
uses an existing caller-owned private directory, prints the artifact path and
keeps it. Each run chooses a fresh artifact filename. The caller chooses the
directory's lifetime, access control, capacity and backup policy.

## Enable the journal and select content

Construct with `NewCheckpointCollaboration` and a non-nil
`CheckpointCollaborationOptions.Journal`. A nil journal retains ordinary
collaboration behavior; capture returns `ErrCheckpointUnsupported`. Existing
`NewCollaboration` callers need no changes. Enabling the in-memory journal does
not open a file, write an artifact or allocate a background storage worker.

`&CheckpointJournalOptions{}` enables the journal with finite default bounds and
content off. Policy descriptions, identities, revisions, omission markers and
safe error categories remain descriptive data. Content off is not anonymization:
choose safe caller-supplied identifiers as well as an appropriate storage policy.

`Journal.Content.Policy.Categories` is a closed, sorted, unique opt-in list:

| Category | Eligible owner-approved content |
| --- | --- |
| `work_messages` | Work goals, responsibility, decision/guidance text and supported recipe/schema descriptions. |
| `reports` | Supported report and terminal response content. |
| `metadata` | Approved participant metadata, restricted further by exact `MetadataKeys`. |
| `handoff` | Host-approved replacement handoff content. |

For metadata, an empty key list includes no values; it never means all keys.
`MetadataKeys` must also be sorted and unique. Selecting a category cannot approve
a rejected proposal or grant access. Unknown categories fail explicitly.
The example's `-content` flag selects only `work_messages`; its default selects
none. Configure choices before construction; the SDK copies these selectors.

Each content category has independent `CheckpointContentBounds`. Zero selects
64 KiB, 256 fields and depth 16. These content bounds are separate from journal,
reader and storage bounds. Omitted content is not recovered from diagnostics or
native state. No selection includes native credentials, private native
configuration, callback bodies or live tool handlers. Persisted policy and grant
descriptions cannot execute policies or authorize tools when read later.

## Admission, capture and durability

| Observation | What it establishes |
| --- | --- |
| Submission to a caller-owned input channel | A submission, before the SDK's admission decision. |
| Admission receipt | Accepted in memory, subject to runtime bounds and policy. |
| Outcome or diagnostic event | Runtime evidence; no filesystem durability promise. |
| `CaptureCheckpoint` / `CaptureCheckpointWithOptions` | An immutable validated owner cut in memory; no store operation. |
| Confirmed `CheckpointDurabilityReceipt` | The store synchronized and read back that exact artifact. |
| `ReadCheckpoint` or `Header` | Validated descriptive bytes; no durability confirmation or execution authority. |

Capture may occur while native work or host callbacks remain physically active.
It preserves those phases instead of converting logical completion into physical
settlement. It validates installed owners, original causal references and journal
evidence under their synchronization. Incomplete or unsupported coverage returns
an error with no partial artifact. Context cancellation and finite copy/encoding
bounds can also reject capture. Do not use capture failure as permission to
substitute an older checkpoint for the requested cut.

`Checkpoint` accessors return independent copies. Previously captured handles do
not change when work finishes, grants are revoked, a later cut is committed or a
store closes. `Bytes` contains the complete canonical artifact; `Payload` is the
validated JSON history. `ArtifactDigest` identifies exact envelope bytes. Digests
detect identity/corruption under the format's checks; they are not signatures or
proof of authenticity.

## Choose a lineage and own the store

For a destination's first cut, call `CaptureCheckpointWithOptions` with a chosen
`StoreID` and no `Parent`. Generation is one. An omitted StoreID selects a fresh
identity. For its next cut, pass the original immutable artifact as `Parent`;
the child retains that store identity and binds its parent's generation and
payload/artifact digests. An explicitly supplied child StoreID must agree.

Keep separate parents for independent destinations. `Commit` checks parent CAS:
stale siblings, foreign lineages and skipped parents cannot replace the confirmed
artifact. It preserves the supplied candidate's ID, bytes and capture position;
it does not silently create a new cut. The convenience `CaptureCheckpoint`
starts a fresh lineage, so use the options form for successive commits.

`OpenCheckpointStore` requires an existing private directory and a safe artifact
path. The current filesystem implementation supports Linux and explicitly
rejects unsupported platforms/filesystems. It validates directory and file
ownership/permissions and rejects unsafe aliases such as symlinks and hardlinks.
Artifacts use mode `0600`. Writer exclusion covers supported filesystem name
aliases; another writer for that target returns `ErrCheckpointBusy`. Errors
expose safe operation/category labels without disclosing the path or arbitrary
underlying diagnostics.

The caller must close every opened store. Collaborations and orchestrators never
own it. `Close` stops admission, joins any physical store operation and releases
descriptors/writer exclusion. On Linux it explicitly unlocks its owned file
description before closing descriptors, so an inherited descriptor cannot extend
SDK writer exclusion beyond Close. Captured/read handles remain usable afterward.
Operations are synchronous with one physical owner; concurrent calls can return
Busy. There is no hidden retry, automatic confirmation or background queue.

## Pending artifacts and crash boundaries

Inspect both the returned error and receipt. A nonzero receipt may accompany
`ErrCheckpointUnconfirmed`. `Snapshot` separates the last confirmed artifact
from the exact pending candidate. Retain that candidate identity; do not replace
it with a recapture, stale parent or another artifact after uncertain publication.

| Boundary | Visible/retained state and next action |
| --- | --- |
| Before publication, including temporary write/file sync/verification | The candidate is not published; the previous confirmed artifact remains retained. Temporary cleanup is attempted. After successful cleanup and correction of the original failure, the same candidate can be submitted again within the remaining store limits. |
| Rename attempted, or later cancellation/synchronization/readback fails | Publication may be uncertain. The exact candidate remains pending; the visible target may still be old bytes or may be the candidate. |
| Successful commit | Receipt is confirmed for the candidate's exact digest and header. |
| Receipt lost or process reopened | Existing target bytes are validated and retained as pending, even if a prior process had a confirmed receipt. |
| Corrupt/truncated/incompatible target | Open/read fails; temporary files are not treated as a committed fallback. |

Cleanup can itself fail, leaving an owned temporary file and causing subsequent
commits on that open store to return Busy. For failed commits that retained a
successfully constructed temporary, `Close` attempts removal again. Failures
during temporary construction can leave files outside that retry. Check the
returned close error; even successful closure does not guarantee removal of
every leftover file. Reopened target bytes remain pending until explicitly
confirmed, as described below.

`Confirm(ctx, pending.ArtifactDigest())` synchronizes and verifies the exact
pending bytes and identity. It never publishes another write or advances lineage.
A wrong digest conflicts; old visible bytes after a failed rename cannot confirm
the candidate. Failed confirmation retains the pending identity. Reinspect the
error and snapshot, correct the underlying storage condition, and confirm only
the exact retained artifact. After success, repeated exact confirmation and reads
remain inert. The example closes/reopens after success to show explicit
confirmation independently of the original receipt.

A crash can leave owned temporary files, an old target or a published target
without a retained confirmation. Atomic replacement prevents a partial temporary
write from masquerading as the committed target. A confirmed receipt describes
the store's synchronization/readback protocol, subject to the operating system
and filesystem's guarantees; it cannot promise survival of every hardware fault.

## Physical uncertainty and recovery limits

Committed terminal state is immutable in its recorded history. This does not
promise exactly-once external effects. A timed-out or cancelled logical work item
may still have native execution, an effect, replacement preparation, a callback
or a liveness handler physically draining. Checkpoint physical phases, fences,
partial outcomes and unknown spending retain that distinction. Unknown cost is
not zero, and logical completion does not release original physical ownership.

Reading or confirming does not rerun models, tools, policies or callbacks, add a
second ledger charge, restore grants, recreate agents or resume a collaboration.
Automatic resume/replay is outside this feature. Event delivery and in-memory
receipts remain separate from durability.

## Explicit blocked recovery

Seal current implementations and inputs with `NewCheckpointRecoveryConfiguration`,
then call `CheckpointPreparation.PrepareRecovery` with the exact source and its
durability evidence. The returned core is empty and paused. Obtain its tools before
starting candidates, or bind a generic bridge after starting them. Reserve the
whole exact cohort with `ReserveCandidates` and wait for all three host validators.
For H1, `WithReplacements` returns a separate sealed configuration. Create journaled
source runtimes with `NewCheckpointCollaborationWithReplacements` when callback
identities must be known from genesis.
Pure peer proposal history and recovery origins require `explicit_recovery_v1`;
older readers reject that feature before interpreting the new evidence.

`CheckpointReservation.Resume` also requires a sealed `CheckpointRecoveryAuthority`.
Its callback must establish real exclusion of every old runtime before returning
an exclusion context and release function. Hold that exclusion until the recovered
core finishes; expiry stops the recovered core. Store confirmation, checkpoint age
and process-local leases do not establish exclusion of another process.

Resume installs the whole cohort and blocked original history in one transaction.
Fresh work uses ordinary intake. Imported incomplete work cannot run, publish old
outputs or replay effects. Original attribution, omissions, uncertain physical
ownership and known usage survive subsequent recoveries. Current limits can narrow
recorded limits. A source with missing supervisor bounds cannot authorize recovery
of that adapter. Identical concurrent retries share one receipt; changed payloads
conflict without another authorization call. Failed attempts release their own
reservations and leave borrowed agents open. The receipt is in memory and does not
confirm checkpoint durability. Explicit historical dispositions and fresh
continuation use the host entries below. The integrated D1/D2 acceptance evidence
and epic #20 scenarios are recorded in the recovery conformance map.

The [public recovery recipe and supported profiles](checkpoint-recovery-recipes.md)
show both construction orders through actual fresh continuation. The
[reconstructed recovery conformance map](checkpoint-recovery-conformance.md)
records child acceptance, the epic #20 integration audit and capability limits.

## Integrated acceptance evidence

The [acceptance matrix](checkpoint-acceptance.md) maps parent issue #43's contracts
to deterministic runtime, storage and public conformance tests. Run the complete
normal/race suites, vet, both downstream compilation checks and offline examples
on the final integrated tree before closing that parent. Documentation and a
successful compile alone do not establish the full matrix.

## Exact historical host dispositions

After Resume, read `Snapshot().WorkOwnership.Fences`. Each historical fence has
an independent `Recovery` target: exact source checkpoint and artifact digest,
current incarnation, original work/assignment/agent/epoch and owner revisions,
source row, evidence digest, and the complete ordered operation-reference set.
Copy that entire target into `WorkTransaction.Dispositions`, choose an outcome,
and call the existing `ApplyWorkTransaction` host entry. The installed ownership
validator runs outside locks. Its complete read set and targets are checked again
in the final C3 transaction. Dispositions cannot mix with live ownership effects.

`keep_unresolved` explicitly retains uncertainty; `not_started`, `settled` and
`failed` record host evidence about the imported operation; `abandon` records the
host's decision to abandon semantic continuation. Each changes only a separate
canonical disposition observation. Original physical rows, effects, outcomes,
reports and money remain unchanged. `PhysicalSettled` continues to describe the
original evidence; a host observation never releases a physically running local
worker. Independent fences and their uncertainty remain unchanged. These
observations alone never start a task, approve work status or unblock continuation.

Transactions are bounded by the existing ownership effect/text/history limits
and journal ceilings. Repeat the exact transaction ID and payload after losing a
response to retrieve its retained receipt without another validator call; changed
payloads conflict. A later decision needs a new ID and the latest target's
`ObservationRevision`. Successful observations enter D1 atomically before their
in-memory effects. Only a separate explicit checkpoint/store operation establishes
durability. Recapture and another recovery retain observations with their original
provenance; a new incarnation requires new exact targets. Captures containing the extended recovery origin or
these observations require `historical_dispositions_v1`; older readers reject it.
Native conversation resume remains unsupported.

## Intentional fresh continuation

After exact host dispositions, pass a separate `WorkTransaction.Continuation` to
`ApplyWorkTransaction`. Supply the current `Recovery.Incarnation`, original
`WorkID`, exact current slot's `AssignmentID`, `Epoch`, `Revision`, and participant,
plus bounded new `Content`. Copy the complete current `WorkOwnership.Revision`
into the transaction. Its new ID identifies the fresh native intent; do not reuse
a prior native intent ID or the reserved `ping-` prefix. The source must have an
original ownership slot and its original ownership policy.

Every independent historical fence must have a `not_started`, `settled`, or
`failed` disposition. `keep_unresolved` and `abandon` prevent continuation.
Terminal work cannot reopen. The existing host ownership validator and final C3
read set authorize a new generation on the current lease. Old prompts, routes,
callbacks, grants and native conversations never become execution inputs.
Historical reports, omitted content, physical facts and money retain their
original identities. Provide any desired summary explicitly as new content.

For multiple assignments, supply one intent per imported slot. The ordinary
oldest-eligible delivery scheduler waits for all slots and dependencies before
starting work. Pipelines additionally require a newly supplied `PipelineInput`
for each intent, validated by the installed graph; all intents in that work must
agree on the new typed root. New stage generations use the existing graph,
policies and remaining attempt/history bounds.

The transaction receipt confirms logical admission, not native task acceptance.
Exact retries return the original receipt without another validator or task.
Normal controller/provider and spending admission still apply, producing one
ordinary ledger row per accepted task, including accepted financial denials;
preaccept rejections produce none. Original count reservations, repair/ping
history and absolute deadlines do not reset. Rebound agents use their actual
Orchestrator's financial domain; source accounting stays descriptive and unknown
amounts remain unknown. Disposition or policy waits acquire no native permit.
