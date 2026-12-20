# Agents, tools and results

This reference describes the common Go contracts. Start with the [quickstart](../README.md) and
[runnable example catalog](../examples/README.md) . Provider-specific setup and transports are in
[compatibility](../sdks/compatibility.md) .

## Agent lifetime, queues and quotas

`Start` creates an independent instance every time, including when names or providers match. Messages execute in
submission order within an instance. All instances share the orchestrator's concurrency limit (default four). An idle
object keeps its harness alive; call `Close` to cancel outstanding messages and release resources. A finalizer supplies
best-effort cleanup. `team.Close()` closes remaining controllers. Task handles do not keep their public agent object
alive; keep the agent while using them.

A message's context controls queued and running work. A wait's context stops only that wait. Repeated `TaskHandle.Wait`
calls return the same outcome. `agent.Wait(ctx)` captures a barrier over messages already accepted and returns their
combined errors; later submissions do not extend it. `agent.Results()` returns completed outcomes in submission order,
including failures. Every accepted message receives a distinct task ID and ledger row, including cancellations.

`team.Run(ctx, name, prompt)` uses an orchestrator-owned instance for that name and waits for one message. Concurrent
first submissions for the same name share one initialization attempt; different names initialize independently. A
waiting caller can cancel its wait without canceling that attempt. Backend initialization uses the initiating caller's
context. `Parallel(ctx, tasks...)` submits in input order and returns all outcomes in input order. A failure does not
cancel siblings. Explicit `Start` instances and wrapper instances have separate conversations. Initialization failure
rejects the submission before any task is accepted; a later call can retry initialization.

Set `Options.QueueCapacity` to a positive value to bound queued messages **per instance**; zero keeps the unlimited
default. The bound includes the head while it waits for execution capacity, and excludes turns holding execution slots
or finalizing their outcome. Submission is fail-fast: `errors.Is(err, agents.ErrQueueFull)` identifies rejection before
a task, handle, or ledger row exists. For ordinary submissions, a canceled accepted message retains its place and queue
capacity until FIFO processing records its cancellation. A string message submitted with an already-canceled context is
still accepted for accounting when capacity is available; a full queue rejects it. `Run` and `Parallel` expose the same
submission errors. Content submissions also require successful validation and snapshot preparation before acceptance.

Set `Options.MaxAcceptedTasks` to bound lifetime accepted host tasks across an orchestrator, and
`AgentConfig.MaxAcceptedTasks` to bound each instance created from that named template. Both are nonnegative; zero is
unlimited. Explicit `Start` instances, the name's `Run` /`Parallel` wrapper, and forked instances each have their own
instance quota and share the orchestrator quota. A fork starts a fresh instance count; creating or closing an instance
never replenishes the orchestrator quota. Collaboration submissions use the same admission check. Provider-managed
native children are outside host-task counting; their usage retains its existing accounting owner.

Exhaustion returns `errors.Is(err, agents.ErrTaskQuotaExceeded)` before a handle, acceptance event, or ledger row
exists. Every accepted task consumes the quota permanently, including later cancellation, execution failure, or spending
denial. Invalid input, queue rejection, and failed acceptance do not consume it. Existing queue, concurrency and
spending limits still apply; quotas do not change FIFO, retained results, repeatable waits, or actual accounting.

These quotas bound accepted-task counts and new per-run retention, not result byte size or a shared ledger's history
from previous runs. The SDK does not evict history, spill results, replay work, roll conversations, or reset financial
owners. Hosts that rotate sessions must explicitly close/retain old agents and start fresh instances; a new orchestrator
resets its run quota and spending owner, while retaining the same ledger preserves earlier rows. To bound ledger
history, explicitly archive/retain the old ledger and provide a new one. New sessions and ledgers have new ownership and
do not carry prior spending allowances or conversation baselines automatically; retain required evidence and enforce any
cross-run financial policy in the host.

`Options.ProviderConcurrency` adds positive limits by provider, for example
`map[agents.Provider]int{agents.Codex: 2, agents.Claude: 1}` . Omitted providers have no extra cap. Provider and global
capacity are granted together; provider-blocked work reserves no global slot. Admission follows arrival order among
eligible instance heads, while provider-blocked heads can be bypassed. Each instance keeps its own FIFO order;
cross-instance submission order is not promised. Limits cover turns, including streamed-output completion and output
validation, rather than agent initialization or idle harnesses.

`agent.Status()` returns that instance's logical ID, name, provider, shutdown flag, and `Queued` , `Running` , and
`Finalizing` counts. `team.Status()` returns the same counts for all owned instances and each provider in one
synchronized snapshot. `Running` means holding execution slots; `Finalizing` means writing accounting or delivering the
terminal lifecycle event after releasing those slots. Completed history is excluded, and released instances disappear
from team snapshots; a retained closed agent still reports its final zero counts. Returned maps and slices are
independent copies. Queue limits do not bound retained results or ledger history.

## Native setup and login

Go 1.27.5+; native runtimes target Linux amd64/arm64. Live execution requires installed official binaries; Node and
Python are unnecessary.

Use `PrepareRuntime(dir)` , `InstallRuntime(ctx, dir, providers...)` , and
`runtime.Login(ctx, provider, LoginOptions{})` . Prepare writes private metadata without downloading; Install verifies
official artifact checksums and exact versions in staging before atomic promotion. Setup serializes concurrent
installers and reuses verified binaries. Interrupted stages are discarded on the next setup. Unrelated directories and
old adapter directories are rejected; choose a fresh directory for migration. Running agents never install or upgrade
runtimes.

Set `AgentConfig.Billing` explicitly when choosing API billing and provide credentials through `SDKRuntime.Env` or the
inherited environment. Codex, Claude and Antigravity default to subscription access. Conflicting subscription/API
settings fail before work; API state is kept separately. The library never silently switches to API billing. Provider
applications manage credential storage and renewal; cached authentication can still expire. See
[authentication and compatibility](../sdks/compatibility.md) .

## Go tools and callbacks

See the [tool and callback example](../examples/questions/main.go) . Register tools on `AgentConfig.Tools` . Each agent
gets an authenticated loopback Go MCP endpoint. Each endpoint snapshots its ordered tool catalog and compiles validators
once for concurrent invocation. Later changes to caller-owned definitions do not alter the admitted catalog.
Self-contained JSON Schemas validate arguments before handlers execute; external schema downloads are rejected. Argument
errors can identify a schema-owned top-level field and its numeric bound or expected type, without echoing submitted
values. Other validation errors give generic schema guidance; arbitrary handler failures remain redacted MCP errors. Put
important limits in tool descriptions too, because native tool presentations may omit schema constraints. Registered
tools are an explicit capability grant; native permission policy can still affect when a harness calls them.

`OnQuestion` handles typed questions; return one answer per QuestionID with selected OptionIDs or permitted Text.
MultiSelect permits multiple IDs; Notes accompany choices only when AllowNotes permits. Shared MCP IDs retain caller
values; native option IDs are host-generated and callback-scoped. Labels are not IDs. Cancel the whole request with
`QuestionResponse{Canceled: true}` and no answers; invalid membership/cardinality fails explicitly. See the
[question example](../examples/questions/main.go) for rendering headers, options and previews.

For provider cancellation races and native mappings, see the [question example](../examples/questions/main.go) and
[pinned provider contracts](../sdks/compatibility.md) for callback fields, request-scoped IDs, response cardinality and
cancellation races. Question cancellation may leave the native turn running.

Sensitive questions require both `OnQuestion` and `AllowSensitiveQuestions: true` ; otherwise they are rejected before
delivery. The SDK excludes question content, answers and callback errors from diagnostic events and spending records.
Answers still reach the model, whose subsequent output can contain them. Keep your renderer, application logs and
model-output handling appropriate for that content. See the
[interactive question example](../examples/questions/main.go) and [provider support](../sdks/compatibility.md) .

`OnInput(ctx, question)` continues to answer the shared `request_input` tool even when `OnQuestion` is configured.
Native questions prefer `OnQuestion` ; a single nonsensitive free-text question can fall back to `OnInput` .
`OnApproval(ctx, ApprovalRequest)` separately returns `AllowOnce` or `Deny` . Questions never grant authorization.
Unhandled approvals are denied. Native automatic permissions and hooks remain provider-specific; `AllowOnce` never saves
a permanent grant.

Read loops keep running while callbacks execute. Tools and callbacks should honor cancellation. Arbitrary Go callback
code cannot be forcibly terminated. `Options.OnEvent` receives task lifecycle, tool lifecycle, and approval-request
events; it can run concurrently. Keep it quick and concurrency-safe; do not synchronously close or wait on the same
agent from a callback. Raw native auth frames, stderr, provider errors, and tool arguments are excluded from SDK
diagnostics/events. Your tool outputs and final model answers can contain whatever content your workflow supplies.

Each accepted message publishes exactly one `task.queued` event synchronously during submission, including while an
earlier backend turn is blocked. Its callback runs outside SDK locks and finishes before that task can publish
`task.started` or a terminal event, including cancellation. Callbacks can read `Status` , `DetailedStatus` , and
`Results` . Rejected submissions publish no queue event and create no task or spending entry. A slow queue callback
delays its submission and task execution without holding a native execution slot; callbacks for different tasks can
overlap.

Go MCP `tool.call` and `tool.result` events include JSON `Data` with a host-generated `callId` , registered tool `name`
(or `unknown` ), `status` and safe `error` text. Calls rejected by input validation produce both events even though the
handler does not run. Result statuses are `succeeded` , `invalid_arguments` , `handler_error` or `canceled` .
Handler-only logs therefore do not count every model tool attempt; use these events for that accounting. Client request
IDs, arguments, handler outputs and raw errors are excluded.

`Agent.NativeChildren()` and `native.child` events observe supported native child activity across parent-turn
boundaries, with host IDs, explicit unknown attribution, and retained recovery snapshots. Child counters do not add
ledger charges. Native concurrency and spending coverage vary; see
[native child observation](../sdks/native-children.md) .

## Streaming output and native progress

Set `AgentConfig.StreamOutput: true` to receive native content through `Options.OnEvent` . The default emits no model
content. Treat these opt-in events as an explicit content surface: model-authored text can repeat prompt secrets or tool
results. Apply your own storage and display policy.

| Event type | JSON `Data` | Consumer action |
|---|---|---|
| `output.delta` | `OutputEvent`: `messageId`, `blockIndex`, `text`, `phase` | Append text to this message block |
| `output.message` | Same fields | Replace this block with the authoritative snapshot |
| `native.progress` | `NativeProgressEvent`: `id`, `kind`, `status` | Update the native operation's metadata |

Each native content/progress event in this table carries the existing task ID, agent name and provider. Message and
operation IDs are host-generated, scoped to the task, and never native conversation IDs. Keep state by task, message and
block; do not append a snapshot to accumulated deltas. Blocks are zero-based. Phases are `unknown` , `commentary` ,
`partial_answer` or `final_answer` when supplied by the provider. Multiple messages can belong to one task. `Wait` and
`Result.Text` remain authoritative for the whole task; progress completion does not mean the task completed. Streaming
also works with `OutputSchema` , but partial text is not validated JSON; only `Result.Structured` is validated.

Native content delivery uses one worker per running native instance, preserving its event order while its parser
continues consuming usage and replies. Pending content/progress is bounded to 256 events and 1 MiB of encoded `Data` ,
plus one in-flight callback. Exceeding either bound fails the task with `ErrStreamBackpressure` ; a content callback
panic returns `ErrStreamHandler` without its panic value. Both stop the uncertain native conversation. Cancellation and
native failure can discard queued events; partial result text and available accounting are retained. Successful `Wait`
waits for delivery to finish before returning.

Callbacks must return promptly and remain concurrency-safe. Lifecycle callbacks and HTTP Go-tool events captured during
an active `Run` retain synchronous delivery. Native HTTP tool events identify the instance and available child identity,
without an originating task or collaboration-work association; between-turn tool events use the asynchronous instance
observer described in [Native child observation](../sdks/native-children.md) . Arbitrary Go callback code cannot be
terminated. Cancellation releases task completion even if a content callback remains blocked; that failed native
instance rejects later messages before creating another delivery worker. The one in-flight callback can finish after
cancellation. Close the instance and start another only after addressing the blocked consumer. Do not synchronously
close or wait on the same agent from its callback.

Run `go run ./examples/streaming` for an offline append/replacement demonstration, or add
`-live -runtime .runtime -provider codex` for a prepared native agent. Live mode consumes quota.

Progress normalizes statuses to `started` , `running` , `completed` , `failed` , `denied` or `unknown` . Kinds use
provider allowlists: Codex command/file_change/mcp_tool/tool/web_search/compaction; Claude/OpenCode tool; Antigravity
read/edit/delete/move/search/execute/fetch/switch_mode/other, falling back to tool. Missing frames never imply
completion. IDs differ from Go MCP call IDs. Metadata excludes tool names/arguments/results/paths, arbitrary progress,
reasoning, errors, auth frames and stderr. Native loops/tools/skills remain provider-owned; capability-gated
[graceful interruption](../sdks/interruption.md) needs settlement and original Run return.

## Structured output

Set `AgentConfig.OutputSchema` to request schema-constrained JSON for every message on that agent. The schema is copied
and compiled during `New` . References resolve within the schema or the validator's bundled standard JSON Schema
resources; network and file retrieval are disabled. Nil preserves ordinary text output. An empty schema object accepts
any JSON value, subject to the native provider's schema restrictions.

`Result.Structured` contains one locally validated JSON value, separate from `Result.Text` . It is serialized from the
validated document: duplicate object members resolve to their last value, whitespace and key order may change, and
numeric precision is preserved. Codex's text answer can itself be the JSON; Claude can return ordinary answer text
alongside its `structured_output` result. Missing output, malformed JSON, or a schema mismatch returns
`ErrInvalidStructuredOutput` and leaves `Structured` absent. Spending and text are retained, and a completed native
conversation remains available for follow-ups after a local validation failure. Native execution failures and uncertain
interruptions keep their existing conversation-failure behavior. Invalid schemas return `ErrInvalidOutputSchema` ;
decoding into an incompatible Go type returns `ErrDecodeStructuredOutput` , and decoding absent output returns
`ErrNoStructuredOutput` . These errors do not echo model output values.

| Backend | Native constraint | Shared JSON validation |
|---|---|---|
| Codex 0.172.0 | `turn/start.outputSchema` | Final answer JSON |
| Claude Code 2.1.337 | `--json-schema` | Native `structured_output` field |
| Antigravity CLI 1.5.28 | No reviewed schema constraint | Requested schema rejected with `ErrUnsupportedOutputSchema` before model work |
| Custom `Backend` | Backend's responsibility | Set `Response.Structured`; the orchestrator validates it |

The native providers accept their own JSON Schema subsets; local schema validity does not guarantee that a provider
accepts every schema. Native refusal remains an execution error. The SDK does not emulate native schema enforcement with
prompt instructions. Shared `OutputSchema` and Codex's legacy `Native.turn.outputSchema` cannot both be set. The legacy
native option still returns ordinary text without the shared validation/decoding contract. Structured data is excluded
from SDK diagnostics and ledger records; explicitly returned text and JSON can contain workflow data.

Run `go run ./examples/structured` for an offline planner-to-reviewer JSON handoff. Its `-live -runtime .runtime` mode
uses prepared Claude and Codex runtimes and consumes provider quota.

## Errors and capability discovery

Use `errors.Is(err, agents.ErrAuthenticationRequired)` for categories and `errors.As(err, &sdkError)` with
`var sdkError *agents.Error` for safe provider/operation context. Categories include `ErrUnsupportedFeature` ,
`ErrUnavailable` , `ErrModelUnavailable` (also unavailable), `ErrProtocolFailure` , `ErrConversationLost` ,
`ErrBackpressure` , `ErrOwnershipConflict` , `ErrInterrupted` , `ErrBudgetExhausted` , `ErrBudgetUnknownCost` and
`ErrNativeFailure` . Existing sentinels such as `ErrQueueFull` , `ErrUnsupportedContent` , `ErrUnsupportedOutputSchema`
and question/stream errors still match. Wrapped `context.Canceled` and `context.DeadlineExceeded` remain usable. Task
cancellation is interrupted; canceling a wait stops only that wait.

Native classification uses explicit fields in the [pinned error contracts](../contracts/errors.md) . Generic provider
errors stay `ErrNativeFailure` ; diagnostic text is never parsed for authentication or model availability. Native errors
retain no raw frames, stderr or arbitrary payload through their unwrap chain. Custom backend errors retain their
existing behavior.

`SupportSupported` , `SupportUnsupported` and `SupportUnknown` describe the shared adapter. `AvailabilityAvailable` ,
`AvailabilityUnavailable` and `AvailabilityUnknown` independently describe cached runtime observations. For features
gated by provider advertisements, an explicit false advertisement is unavailable and an absent advertisement is unknown.
Check both fields. `Evidence` names the reviewed contract; `RuntimeEvidence` names the observed field. Unknown feature
names return unknown. `BindingFeatures` preserves the native manifest's reviewed claims, including native features the
shared adapter does not expose. Graceful interruption is supported by the reviewed Codex adapter through optional
controls; Claude and Antigravity interruption and shared resume remain unsupported. Native history forks support the
reviewed Codex and Claude adapters; see [native history forks](../sdks/forks.md) for exact capability and ownership
limits. See [graceful interruption and continuation](../sdks/interruption.md) for exact settlement and ownership limits.

Snapshots are independent copies with a binding version, protocol, observation time and state. Static state is
`reviewed` ; initialized native state is `initialized` ; an unusable native instance is `lost` . Existing ACP
initialization supplies image/resource, HTTP MCP and instruction advertisements. Its requested model's membership in an
explicitly returned session catalog is a separate observation; a missing catalog remains unknown, even if model
selection succeeds. Catalog membership does not establish entitlement or guarantee model-level content support. Static
`ReviewedCapabilities` snapshots report unknown availability. Codex and Claude do not advertise these shared feature
booleans in their current initialization contracts, so availability for features gated by those advertisements remains
unknown. Codex `FeatureInterrupt` and native history forks use pinned operation contracts rather than feature
advertisements. Codex reports fork availability after initialization; Claude reports it after a successful source result
establishes native history. This API does not submit a prompt to discover more information or refresh
credentials/entitlements. Image/resource support covers only the [documented content subsets](../sdks/content.md) .

`SDKRuntime.Preflight(provider)` and `team.Preflight(configuredName)` query support before Start without installation,
authentication or model work. `FeatureHTTPTools` , `FeatureHostCollaboration` and `FeatureCollaborationInvocation`
distinguish ordinary HTTP tools, host coordination and privileged model invocation. All bundled adapters report the last
as unsupported; custom backends without optional `BackendPreflight` claims remain unknown. See
[collaboration preflight and the complete host-mediated flow](collaboration-preflight.md) .

`SDKRuntime.Capabilities(logicalAgentID)` reads the same cache and returns `ErrUnavailable` for missing or closed
agents. Prefer `Agent.Capabilities()` to keep instance identity private. Custom backends can implement optional
`BackendCapabilities` ; existing backends compile unchanged and otherwise return an unknown snapshot. A closed agent
returns `ErrClosed` , which also matches unavailable.

Recover explicitly: authenticate with `SDKRuntime.Login` when required; change unsupported input/configuration; check
provider access for unavailable models or features; wait or reduce submissions after backpressure; resolve conflicting
ownership/configuration before retrying initialization. A protocol failure, native interruption or lost conversation can
leave execution uncertain. Inspect the outcome and start a new agent when appropriate. Conversation loss describes this
SDK instance's inability to continue, not proof that a provider deleted persisted history. Accepted work is never
replayed automatically; retries can duplicate effects.

## Correlate shared work

Every accepted message exposes its SDK instance `AgentID` on events, results, and spending rows. It is the same ID as
`Agent.Status().AgentID` , including when two instances have the same configuration name. Native conversation IDs stay
private.

Use `MessageWithOptions` with `MessageOptions.Correlation` for explicit per-message collaboration labels:
`CollaborationID` , `WorkID` and `Participant` .

Supply all three labels as valid UTF-8 together, or leave all empty for ordinary messages. Invalid UTF-8 is rejected
before acceptance so JSON persistence cannot change the identity. `Participant` is a caller-assigned stable alias. Reuse
it on a replacement agent while the SDK assigns a distinct `AgentID` ; prior events and ledger rows retain the original
instance identity. These labels express attribution and grant no ownership or permissions. Peer-delivery and supervisor
code can submit turns with the same work identity using this API; it does not create those patterns or observe native
child agents.

`MessageContentWithOptions(ctx, options, blocks...)` adds the same labels to an ordered content message. Existing
`Message` , `MessageContent` , `Run` , and `Parallel` calls continue to work with empty collaboration labels. Backends
receive copied labels and the accepted `TaskID` in `Request` ; event identity is stamped by the SDK even if the backend
supplies different labels.

`Agent.DetailedStatus().Tasks` and each row in `team.DetailedStatus().Agents` contain independent snapshots of
unfinished tasks, sorted by `TaskID` . Each task has its correlation and a `State` of `queued` , `running` , or
`finalizing` , consistent with the existing queue counters. Completed tasks leave these snapshots; results and ledger
rows retain their historical attribution. The detailed methods return `AgentDetails` and `WorkloadDetails` . Existing
`Status()` methods and the comparable `AgentStatus` value retain their original shapes and equality semantics.

`Ledger.SummaryFor` accepts `AgentID` and embedded `Correlation` filters in addition to name, run, and provider.
Nonempty filters combine with AND; empty fields match all values. See the [`SpendingFilter` definition](../spending.go)
for filter fields.

Old ledger rows keep absent identity fields empty and unknown costs unknown. A collaboration filter does not assign an
identity to an old unlabelled row.
