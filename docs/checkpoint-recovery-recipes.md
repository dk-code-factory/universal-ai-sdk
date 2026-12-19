# Public recovery recipes and supported scope

Run the public-only [recipe](../examples/collaboration/recovery/recipe/recipe.go)
without credentials, internal imports, native binaries or network services:

```sh
go run ./examples/collaboration/recovery
go run ./examples/collaboration/recovery -bridge
go run ./examples/collaboration/recovery -content
go run ./examples/collaboration/recovery -bridge -content
```

The ordinary order prepares the core, gets its fixed tools, then calls `Start`.
The bridge order installs the generic catalog and starts the candidate before
the recovered core exists, then explicitly binds that exact instance. Neither
order installs tools on a running unprepared agent. The external-package
`TestCheckpointPublicRecoveryRecipe` executes all four combinations.

The recipe captures an actual in-flight task. `PrepareRecovery` seals current
implementations and leaves the returned core paused. `ReserveCandidates` reserves
the complete exact alias/source-instance/current-instance cohort; its three host
validators approve recovery, current grants and installed profile separately.
`Resume` acquires the host's old-runtime exclusion and atomically installs blocked
history. Exact retries return the original activation receipt without a model call.

Here, `old.Close()` cancels and joins the only cooperative old runtime. The host
therefore knows it is stopped, including post-cut actions. The recipe copies every
historical fence's entire `Recovery` target into a `settled` disposition. A separate
transaction supplies new content for the exact original ownership slot and current
incarnation/revisions. Its actual outcome and ledger row come from ordinary SDK
execution. No outcome, status-policy success, cost or ledger row is fabricated.
The fake reports no accounting: unknown spending stays unknown.

Distributed hosts must supply real exclusion of every runtime able to act on the
old collaboration, retaining it until the recovered core finishes. A checkpoint
digest, store writer lock, local lease or old checkpoint age cannot provide that
exclusion. If exclusion expires, the recovered core stops. External resources
still need host idempotency, fencing and transaction semantics.

`Close` releases borrowed agents without closing them. The recipe checks both
old and rebound agents remain open, then the caller closes their orchestrators.
All waits share a finite context and the fake cooperates with cancellation.
No material is fetched: the host supplies the fresh instruction explicitly.
Native conversation IDs, native resume and summary handoff are absent.

## Supported profiles and current authority

The checkpoint envelope is `collaboration-state-v1`, major 1, minor 0, minimum
reader 1. Installed Room, Connection and Pipeline descriptors use the common
version-1 owner configuration and original scheduler, policy, lifetime and
accounting owners. They have no separate restore constructor. For journaled
profiles, use `NewCheckpointCollaboration` with `Room`, `Connection` or `Pipeline`
configuration; the `collab` convenience constructors do not enable a journal.
Pass the current matching configuration to `NewCheckpointRecoveryConfiguration`.

`TestCheckpointPublicInstalledProfiles` installs each actual profile, captures it,
rejects unknown envelope/profile and host-policy versions, prepares and resumes
through the common owner, and admits real fresh work. It checks required room
operations, exact participant aliases, the installed pipeline stage, no native
call during recovery, host-pending status after actual assignment outcomes,
physical settlement and ledger rows (plus the pipeline's host refusal), recapture and
borrowed lifetime. Both construction modes and content off/on are covered.
Connection review/revise history and pipeline callback/branch/join/graph histories
are additionally exercised by `TestCheckpointResumeConnectionHistory`,
`TestCheckpointResumeCanonicalPipeline`, `TestCheckpointResumePipelineSelectionEvidenceLoss`
and `TestCheckpointContinuationPipelineFreshInputsAndEpochs`.

Persisted callbacks never execute. Every installed required semantic identity
must have been known at source capture and match the caller's current kind,
HostID and Version. This includes status, ownership/grant validators, liveness,
replacement factory/validator, review/revise and pipeline status,
transform, branch and join policies when installed. An unknown source identity
cannot be repaired merely by asserting a current identity. New implementations
and fixed catalogs must be supplied by host code and validated before activation.
Historical grant descriptions cannot authorize current resources or native tools.

Content defaults off. Opting into `work_messages`, `reports`, exact-key `metadata`
or `handoff` retains only bounded owner-approved data. Disabled or omitted content
is never inferred from diagnostics or reloaded from a provider. Fresh pipeline
continuations require a new typed root in addition to new slot instructions.
Each imported slot needs a separate intent; every independent fence must have an
eligible exact disposition before continuation. Terminal work never reopens.

Configure category ceilings together with `MaxRecordBytes`: status admission
reserves worst-case JSON escaping for the policy return, result and original/work
images. Independently valid defaults do not guarantee their combined envelope
fits. With `work_messages` enabled, the profile fixture explicitly uses 2 KiB
work-message and 4 KiB report ceilings. A ceiling too large for a protected
terminal record rejects status admission with `ErrCheckpointLimit`
(`status_terminal_bytes`); pipeline work can then cancel without invoking policy.

## Receipts, money and exclusions

The example explicitly uses `AllowUnconfirmed` for its memory-only cut. It claims
no durability. Instead, an application may pass the exact confirmed store receipt
to preparation. Reading/reopening bytes does not inherit confirmation; `Confirm`
must name the retained pending digest. Preparation, reservation, Resume,
disposition and continuation receipts describe in-memory operations. Only explicit
capture/store publication confirms a later state; it does not confirm ledger
persistence. See [storage and content contracts](checkpoints.md) and
[durability/shutdown validation](checkpoint-recovery-validation.md).

Recovery retains original deadlines, counts, repair/ping budgets, physical phases,
partial outcomes, unknown money and historical attribution. Current limits may
narrow the source. Old spending is descriptive; current tasks use the actual
rebound orchestrator's financial domain. An accepted financial denial still has
its ordinary ledger row, while a preaccept rejection has none. Unknown totals
never become zero and source amounts never reconstruct a fresh allowance.

Native conversation resume is unsupported, including explicit `NativeResume`.
Bundled native HTTP tool calls cannot prove collaboration work origin and reject
with `ErrCollaborationOrigin`; the fake recipe does not establish provider support.
There is no implicit startup restore, stale-binding substitution, automatic replay,
cross-provider context guarantee, portable rollback or exactly-once external effect.
Authenticated provider checks require a separate explicit opt-in.

The [reconstructed conformance map](checkpoint-recovery-conformance.md) links
published parent/child contracts to evidence. Its final verification record belongs
in the delivery PR; parent #44 and epic #20 require their own closure audits.
