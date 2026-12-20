# Collaboration with caller-owned agents

Use `github.com/dkropachev/universal-ai-sdk/collab` for a persistent Room,
fixed two-agent Connection or typed DAG Pipeline. The caller creates and starts Agents, installs their
fixed tool definitions, attaches the exact instances, sends work and decides
aggregate status in Go. The pattern owns one common collaboration engine and
borrows the Agents exclusively until their leases are released.

The [offline recipe catalog](../examples/collaboration/README.md) contains runnable mains. Run `./scripts/check-collaboration-examples.sh` from the repository
root to execute all cases, including checkpoint and recovery content choices.
They use cooperative scripted Backends with
real SDK admissions, native tasks, prepared tool invocations, routing, status
policy and ledger recording. No credentials or native runtime are involved.
See the detailed [Room](rooms.md), [Connection](connections.md) and
[Pipeline](pipelines.md) references for options and defaults.

## Prepare before starting

A Room uses the canonical `peer`, `coordinate`, `participant` and `work`
operations; Pipeline uses that same actual catalog. A review/revise Connection adds `review_revise` and requires all five.
Each adapter supplies its actual catalog; a different pattern must not inherit a
Room catalog by convenience. There are two supported preparation orders:

1. Construct the pattern. Call `pattern.Tools(alias, operations...)`, install the
   definitions in the AgentConfig, then `Start` and `Attach(alias, agent)`.
2. Construct `agents.NewCollaborationBridge(operations...)` and install its
   generic `Tool()` in AgentConfig before `Start`. Construct the pattern later,
   then explicitly `Bind(bridge, alias, agent)` and separately `Attach` it.

Binding selects an already prepared instance and alias. Neither binding nor
attachment installs definitions. Required aliases must be present with canonical
operations, current grants, exact instance leases, a coordinator and Go status
policy before actual admission. Construction before readiness is useful; it is
not proof that work can run. `Core()` exposes advanced common APIs while the
pattern's immutable profile still applies. A Connection's work must name both
fixed participants with distinct responsibilities; malformed pairs are rejected
before native work.

An alias, configuration name and AgentID have different meanings. Two calls to
`Start(ctx, "same")` create distinct instances even though they share a display
name and configured-name financial domain. The SDK stamps actual AgentID,
TaskID, assignment and work correlation. Supplying those strings in content or
arguments cannot grant authority. Duplicate aliases, duplicate instance leases
and unrelated submissions on a borrowed instance are denied.

Tool name, description and input schema are fixed before native startup. Binding,
grants, metadata and status changes do not rewrite the advertised definitions.
Use current `SetToolGrants` to narrow or restore installed operations; it cannot
install a new one. New definitions require a separately prepared replacement.
Native prompt caches may depend on definitions, so treat schema changes as an
explicit startup decision, not a grant update.

Agents without an explicit `AgentConfig.Directory` receive separate SDK-managed
workspaces. Agent/Orchestrator closure cleans these up after backend shutdown;
pattern closure alone does not close borrowed Agents or release their workspaces.
An explicit directory remains caller-owned. Native-history forks do not copy
workspace contents. See [workspace ownership and recovery](../sdks/workspaces.md)
for preservation, recovery and native-child lease limits.

## Inputs, outputs and work lifetime

The caller owns Work and Control channels. A send proposes work; read the
separate Admission to learn whether it committed. Rejected proposals have no
native task or ledger row. The SDK never closes caller inputs. Closing Work seals
intake and drains accepted work; closing Control merely disables controls. Nil
persistent Work is idle until a stop, close or context cancellation.

The SDK owns read-only Admissions, Outcomes, Events and coordinator/status ports.
They are bounded live channels, not replay feeds or hidden collector queues.
Consume the outputs your application uses. If a required output cannot be
published, the engine records explicit overflow and requests cancellation;
abandoning consumers does not turn backpressure into success. `Snapshot()` is a
copied recovery view of accepted work and partial evidence. Read `Err()` and
`Snapshot()` after `Done`, including when a consumer stopped reading. Outcome
closure and Done are separate lifecycle promises; finite consumer cleanup should
check closure with its own deadline.

| Observation | What it establishes |
| --- | --- |
| Submission | Caller sent a proposal; no acceptance yet. |
| Admission | SDK accepted that work under its finite readiness and resource checks. |
| Activation | A delivery token was reserved; announcement and actual execution can still wait. |
| Announcement accepted | A real task was queued with its immutable correlation. It may not have entered Backend.Run. |
| Native execution/result | An exact instance ran and produced available text, structured data, error and accounting evidence. |
| Individual report | A separately attributed participant or supervisor claim, including an explicit progress/completion proposal. |
| Host terminal status | Go StatusPolicy accepted semantic completion, or cancellation/failure made the work terminal. |
| Settled/outcome/Done | All relevant accepted native work, routes, policies, supervisor turns and physical callbacks have actually returned and been accounted for. |

`NewRoom`, `NewConnection` and `NewPipeline` support repeated work under finite history and queue
bounds. Persistent does not mean unlimited storage. `RunRoom`, `RunConnection` and `RunPipeline`
return live handles immediately and require positive MaxAdmittedWork and
MaxElapsed. The count is successful admissions, not input receives or rejections.
At the count cap, extra buffered work remains unread and caller-owned. Sealing
intake does not stop routing, repair or host-policy processing for accepted work.
The original absolute run/work/root deadline remains armed after sealing and
while awaiting host policy. Reports, repairs, reassignments and progress cannot
renew it. Configure finite native-attempt, repair, pending, event, history, byte
and spending limits as well as time bounds; typed exhaustion is not completion.
The public ManualCollaborationClock supports deterministic host tests; it cannot
advance an external native process or enforce arbitrary OS termination.

FIFO retains its token until host terminal status **and** physical settlement.
A native answer awaiting Go acceptance still occupies that token. Finite overlap
can activate other work on independent instances; a shared instance still runs
at most one Backend.Run at a time. Admission order, activation sequence,
announcement records and native entry are distinct. Routing permission does not
choose the next native speaker or bypass global/provider concurrency.

## Routing and Go status authority

Prepared peer tools return immediate receipts. They do not wait inside a native
permit for another agent or for a human coordinator. Go C3 code receives a typed
request and supplies the exact request/proposal/work IDs, revision and approved
recipients/content. Candidate expansion and source identity are frozen at the
request boundary. A delayed decision after relevant group, grant, membership,
assignment or policy changes can be stale. Read the decision result: an input
send alone does not establish applied routing. Exact idempotent retries do not
repeat dispatch; changed retries conflict. Original roots and deadlines remain
bounded. Public route records retain the actual sender, exact recipient instance,
mode, TaskIDs and partial results.

A dedicated C4 supervisor is a separate caller-started Agent with
`agents.CoordinatorOutputSchema()` prepared before Start. Attach it explicitly
with finite SupervisorOptions. Its actual structured result is checked by the
same C3 validator as a code decision. A JSON decision is a suggestion, not an
alternate authority path. Its native tasks retain their own AgentID, configured
name, Orchestrator RunID and accounting. Optional status suggestions still go
through the Go StatusPolicy; refuse them, accept them or reject stale evidence
using the current exact work view. C4 decisions and status policy consume no
fictional extra ledger entry.

Only the Go StatusPolicy chooses successful aggregate WorkCompleted. Native
answers, identical participant completion text, reviewer agreement and
supervisor suggestions remain evidence. The policy receives a copied work view
and exact report. An unchanged decision refuses completion without erasing the
report. Two reports containing `done` remain two immutable reports with distinct
source identities. Discussion stop (C3 `Kind: "stop"`), native completion, Go
acceptance, pattern Stop and caller Agent.Close are separate actions. Pattern
Stop cancels unfinished work; a C3 discussion stop does not accept it.

A semantic terminal status can be visible while Settled is false. Outcomes and
Done still wait for physical callbacks, final accounting, routes and fences.
Reentrant callbacks can read copied snapshots/status/results, but must return
cooperatively and honor cancellation. Do not wait synchronously for the same
agent from its OnEvent callback. The examples use explicit event acknowledgments
and finite command ports; no timer delay stands in for native completion.

## Connection repair and work ownership

Review/revise declares author and reviewer roles in ConnectionOptions. The author
submits an artifact; host routing approves its delivery. The reviewer names that
exact delivered artifact in evidence. A host `request_repair` decision supplies
bounded guidance and an exact artifact/evidence target. The original author uses
the delivered Repair.RequestID to submit a real child artifact. The child keeps
original root/deadline, parent request, reviewer evidence, host decision and
cumulative revision identity. Historical artifacts and routes remain immutable.
An old review cannot retarget a newer artifact. Untyped peer routing cannot
bypass the enabled recipe.

Nil MaxRevisions uses three. A pointer to zero allows initial review but no
repaired child. The final permitted child can still be reviewed and accepted by
Go. Further required repair yields ErrReviewReviseExhausted; `cancel` cancels the
work, while `await_policy` leaves Go authority pending under the original
lifetime. Exhaustion never means success.

W3 dependency/claim/reassignment transactions use exact assignment epochs and
host validation. Retiring an owner does not erase an accepted old task, cost or
started external effect. Explicit unresolved fences require both reconciliation
and actual old physical return; a logical acknowledgement cannot prove rollback.
Do not replay or retarget old side effects. A genuine fresh author task may use
`continue_artifact` only after the delivered ownership checks permit it; its
historical artifact/root/deadline and cumulative revision limits are retained.
The shared conformance cases exercise these boundaries. The ten executable
recipes focus on preparation, routing, status and repair; they do not claim to
exercise every ownership interleaving.

## Typed graph stages

Compile a finite `PipelineGraph` before constructing the pattern. A Pipeline
accepts `agents.PipelineWork` containing an explicitly typed root value; its fixed
graph allocates the assignments. It does not accept arbitrary `AssignedWork`
topology. Every stage declares its input transform, output contract and branch
policy; every dependent stage also declares its join. Invalid graphs, cycles,
root types and incompatible installed output schemas reject before native work.
Install each structured stage's exact schema in AgentConfig before Start.
`Result.Structured` is genuine locally validated data; JSON-looking Text cannot
replace it.

Set `PipelineOptions.StatusPolicy` to a Go callback that receives
`PipelineWorkReport` and `PipelineWorkSnapshot`, and returns a
`PipelineStatusDecision`. When `report.Stage != nil`, it evaluates that exact
output, StageID, AssignmentID and epoch. Return a matching `PipelineStageDecision`
in the decision's `Stage` field to accept its labeled success/failure/cancellation. This decision is mutually
exclusive with final root Status. Refusing a stage cannot run its dependent.
After all dispositions the SDK requests final host policy; Go still decides
aggregate completion independently. A keyed `Core().ProposePipelineStage` can
explicitly reevaluate an existing output without rerunning its native task.

All-successful joins require every selected successful host-accepted source.
All-settled joins retain each declared terminal outcome descriptor. Their explicit
`PipelinePartialDataInclude` policy permits validated failed/cancelled partial
payloads; `PipelinePartialDataOmit` omits those dependency payloads.
Dependency `Outcome` carries only the validated declared payload. An invalid
payload has a nonnil `ValueError` and nil dependency `Outcome`; raw native recovery
outcomes remain in assignment snapshots and stage policy reports.
Explicit partial joins freeze exactly the consumed subset once; unused branches
cancel or settle as declared, and late history cannot rewrite that subset. Each
source must physically seal its native/accounting, routes, policies, callbacks,
pings and ownership effects before dependent execution. Waiting preserves the
original root deadline. Go transforms run without native permits and must return
cooperatively; cancellation does not erase a held callback's physical obligation.

Different StageIDs can use one alias, but keep distinct assignments, epochs and
TaskIDs. A peer `targetStage` selects an existing eligible slot; it cannot run a
future stage or bypass graph dependencies. Graph records and skipped descriptors
are causal evidence, not fabricated native results or additional ledger charges.
`PipelineSnapshot()` exposes copied `PipelineWorkSnapshot` rows with graph history,
`StageReports` and `RouteTargets`. Match a route target by exact ProposalID and
stage identity. The ordinary work snapshot and shared output channel layouts stay
unchanged; stage decision receipts are available in `WorkStatusResult.Stage`.
The [Pipeline main](../examples/collaboration/pipeline/main.go) runs all three join
policies with real Structured/text transforms, failed partial evidence and final
Go acceptance.

## Visibility and streamed output

Host Snapshot is privileged. Participant and coordinator views are projected by
current host visibility and grants. Metadata and groups default to host-only;
explicit GroupVisibility is needed when a coordinator should see a group and
its candidates. A host code coordinator may use approved host evidence, but do
not serialize a full privileged Snapshot into a model prompt. Host access denial
and replacement-required responses are not invitations to mutate tool schemas.
Self-update permits delegate only their bounded host-approved fields and uses.

Opt in with AgentConfig.StreamOutput. Index output by collaboration ID, work ID,
AgentID, TaskID, message ID and block index. An output.delta appends text to that
block; output.message replaces its snapshot. Different tasks may reuse message
and block labels. Callbacks may be concurrent: protect shared rendering state or
send copied events through a finite, cancellation-aware consumer channel. Keep
callbacks quick and make backpressure handling explicit.

The final Result.Text is authoritative native text. Result.Structured is separate
and locally validated against the configured schema before successful
publication. Draft stream text is neither validated Structured nor an explicit
work update. Streaming and native progress do not reset report-based liveness,
create a report or accept aggregate status. One physical reminder can remain
outstanding even after a logical liveness reset; native-child counters do not
provide a new host attempt or a completion signal.

## Accounting, cancellation and native limits

Each actually accepted native task owns its real ledger row, even if execution
later fails, is cancelled or is denied a backend start. Preaccept rejection owns
none. Available failed/cancelled partial text, Structured and monetary evidence
must be retained with exact task identity. Unknown totals stay nil; a known
partial sum is not a complete total. Supervisor accounting belongs to its own
real configured-name/Orchestrator domain. Same-name instances in one Orchestrator
share that name's limits; a different Orchestrator is a different RunID domain.
Configured price estimates and synthetic example amounts are not invoices.

Native-child observations are cumulative progress, not extra billable SDK tasks.
Do not sum repeated parent/child observations into duplicate charges. Child
visibility may be incomplete or lost; unknown origin or missing counters remain
unknown. Neither observed child activity nor child disappearance establishes
host work authority, exhaustive concurrency/spending enforcement or success.

| Backend/capability boundary | Current contract |
| --- | --- |
| Cooperative trusted Go Backend | Prepared tools can execute using its actual Backend.Run context; the offline recipes demonstrate this path. |
| Bundled Codex, Claude and Antigravity HTTP collaboration operations | Exact SDK work provenance is unverified; prepared privileged handlers reject ErrCollaborationOrigin, even with an active parent or authenticated endpoint. Ordinary Go tools retain their contracts. |
| Native-child observation | Optional public capability; pinned adapters do not promise a complete child inventory or additional host-owned child tasks. |
| Structured output | Check actual provider capability; Antigravity's pinned ACP does not support native output-schema constraints. Local JSON validation does not invent that native capability. |
| Cancellation/interruption | Requests cooperative cancellation; destructive native interruption can lose a conversation and retain partial/unknown evidence. It cannot promise OS-child termination or side-effect rollback. |
| Replacement/native history fork | A fresh prepared replacement and a native-history fork are different operations. Optional forks require verified capability and explicit authorization; neither permits automatic replay, copied workspaces or arbitrary cross-provider context transfer. |

Automatic same-alias replacement is not part of these examples or the current
Room/Connection/Pipeline facades. Summary or artifact transfer is not a native full-context
fork and cannot authorize replay.

Consult the pinned [Codex](../sdks/codex.md), [Claude](../sdks/claude.md),
[Antigravity](../sdks/antigravity.md), [child observation](../sdks/native-children.md)
and [native fork](../sdks/forks.md) contracts before selecting a live path. These
collaboration mains have no live switch because native tool availability alone
does not prove privileged work-origin authority. This guide makes no blanket
promise about hidden child work or native built-in interception.

On shutdown, first cancel/release your cooperative callbacks, then Close the
pattern and caller-owned Agents/Orchestrator with an independent finite cleanup
deadline and join. Keep strong Agent references through settlement. A pattern
never implicitly closes borrowed Agents. Busy Detach preserves leases and
original deadlines; clean settled detach/drain permits reuse where the backend
supports it. After destructive cancellation, inspect typed interruption/loss
and partial accounting instead of assuming a reusable conversation or silently
creating a replacement. Arbitrary Go callbacks cannot be forcibly stopped by a
context; production callbacks must cooperate just as the offline scripts do.

For common delivery defaults, liveness, limits, grants and ownership APIs, see the
[collaboration engine reference](collaboration-reference.md).
