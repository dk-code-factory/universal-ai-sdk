# universal-ai-sdk

Typed, guarded datasets are available in the [`data` package](docs/data-pipelines.md).
One pipeline serves many keyed instances and provides scoped ordinary agent tools.
See the [six offline data examples](examples/data/README.md).

[![CI](https://github.com/dkropachev/universal-ai-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/dkropachev/universal-ai-sdk/actions/workflows/ci.yml)

A Go library for workflows that coordinate Codex, Claude Code, Antigravity, and OpenCode. Each agent object owns a private native conversation, a FIFO message queue, Go tools, callbacks, and accounting. Your workflow imports the module and builds its own executable.

```go
import agents "github.com/dkropachev/universal-ai-sdk"

team, err := agents.New(agents.Options{
    Backend: &agents.SDKRuntime{Directory: "/path/to/private-runtime"},
    Concurrency: 3,
    Agents: map[string]agents.AgentConfig{
        "builder": {Provider: agents.Codex, Billing: agents.Subscription},
    },
})
if err != nil { return err }
defer team.Close()

agent, err := team.Start(ctx, "builder") // Initializes; sends no model work.
if err != nil { return err }
defer agent.Close()

work, err := agent.Message(ctx, "Implement the change")
if err != nil { return err }
followup, err := agent.Message(ctx, "Review your changes")
if err != nil { return err }
result, err := work.Wait(ctx)
if err != nil { return err }
review, err := followup.Wait(ctx)
```

`Start` creates an independent instance every time, including when names or providers match. Messages execute in submission order within an instance. All instances share the orchestrator's concurrency limit (default four). An idle object keeps its harness alive; call `Close` to cancel outstanding messages and release resources. A finalizer supplies best-effort cleanup. `team.Close()` closes remaining controllers. Task handles do not keep their public agent object alive; keep the agent while using them.

A message's context controls queued and running work. A wait's context stops only that wait. Repeated `TaskHandle.Wait` calls return the same outcome. `agent.Wait(ctx)` captures a barrier over messages already accepted and returns their combined errors; later submissions do not extend it. `agent.Results()` returns completed outcomes in submission order, including failures. Every accepted message receives a distinct task ID and ledger row, including cancellations.

`team.Run(ctx, name, prompt)` uses an orchestrator-owned instance for that name and waits for one message. Concurrent first submissions for the same name share one initialization attempt; different names initialize independently. A waiting caller can cancel its wait without canceling that attempt. Backend initialization uses the initiating caller's context. `Parallel(ctx, tasks...)` submits in input order and returns all outcomes in input order. A failure does not cancel siblings. Explicit `Start` instances and wrapper instances have separate conversations. Initialization failure rejects the submission before any task is accepted; a later call can retry initialization.

Set `Options.QueueCapacity` to a positive value to bound queued messages **per instance**; zero keeps the unlimited default. The bound includes the head while it waits for execution capacity, and excludes turns holding execution slots or finalizing their outcome. Submission is fail-fast: `errors.Is(err, agents.ErrQueueFull)` identifies rejection before a task, handle, or ledger row exists. For ordinary submissions, a canceled accepted message retains its place and queue capacity until FIFO processing records its cancellation. A string message submitted with an already-canceled context is still accepted for accounting when capacity is available; a full queue rejects it. `Run` and `Parallel` expose the same submission errors. Content submissions also require successful validation and snapshot preparation before acceptance.

Set `Options.MaxAcceptedTasks` to bound lifetime accepted host tasks across an orchestrator, and `AgentConfig.MaxAcceptedTasks` to bound each instance created from that named template. Both are nonnegative; zero is unlimited. Explicit `Start` instances, the name's `Run`/`Parallel` wrapper, and forked instances each have their own instance quota and share the orchestrator quota. A fork starts a fresh instance count; creating or closing an instance never replenishes the orchestrator quota. Collaboration submissions use the same admission check. Provider-managed native children are outside host-task counting; their usage retains its existing accounting owner.

Exhaustion returns `errors.Is(err, agents.ErrTaskQuotaExceeded)` before a handle, acceptance event, or ledger row exists. Every accepted task consumes the quota permanently, including later cancellation, execution failure, or spending denial. Invalid input, queue rejection, and failed acceptance do not consume it. Existing queue, concurrency and spending limits still apply; quotas do not change FIFO, retained results, repeatable waits, or actual accounting.

These quotas bound accepted-task counts and new per-run retention, not result byte size or a shared ledger's history from previous runs. The SDK does not evict history, spill results, replay work, roll conversations, or reset financial owners. Hosts that rotate sessions must explicitly close/retain old agents and start fresh instances; a new orchestrator resets its run quota and spending owner, while retaining the same ledger preserves earlier rows. To bound ledger history, explicitly archive/retain the old ledger and provide a new one. New sessions and ledgers have new ownership and do not carry prior spending allowances or conversation baselines automatically; retain required evidence and enforce any cross-run financial policy in the host.

`Options.ProviderConcurrency` adds positive limits by provider, for example `map[agents.Provider]int{agents.Codex: 2, agents.Claude: 1}`. Omitted providers have no extra cap. Provider and global capacity are granted together; provider-blocked work reserves no global slot. Admission follows arrival order among eligible instance heads, while provider-blocked heads can be bypassed. Each instance keeps its own FIFO order; cross-instance submission order is not promised. Limits cover turns, including streamed-output completion and output validation, rather than agent initialization or idle harnesses.

`agent.Status()` returns that instance's logical ID, name, provider, shutdown flag, and `Queued`, `Running`, and `Finalizing` counts. `team.Status()` returns the same counts for all owned instances and each provider in one synchronized snapshot. `Running` means holding execution slots; `Finalizing` means writing accounting or delivering the terminal lifecycle event after releasing those slots. Completed history is excluded, and released instances disappear from team snapshots; a retained closed agent still reports its final zero counts. Returned maps and slices are independent copies. Queue limits do not bound retained results or ledger history.

## Images and resources

Use `agent.MessageContent`, `team.RunContent`, or `team.ParallelContent` with `ContentTask` for ordered text, image, embedded-resource and resource-link blocks. Existing string methods and the original `Task` type keep their behavior.

```go
result, err := team.RunContent(ctx, "builder",
    agents.ContentBlock{Type: agents.ContentText, Text: "Review this UI screenshot."},
    agents.ContentBlock{Type: agents.ContentImage, Image: &agents.ImageContent{
        MediaType: "image/png", Path: "screenshot.png",
    }},
)
```

Images accept PNG/JPEG/GIF bytes (`Data`) or a regular file (`Path`). Files resolve against the agent directory and are read into bounded copies before acceptance. Caller changes after submission returns cannot alter a queued message. The SDK does not download resource references. `ErrInvalidContent` identifies invalid input; `ErrUnsupportedContent` identifies unavailable transport or unsupported content forms. These rejections send no model prompt and create no ledger row. Actual model acceptance remains provider-specific.

See the [content semantics and provider table](sdks/content.md). `go run ./examples/screenshot` demonstrates a screenshot review offline; `-live -runtime .runtime -provider codex -image screenshot.png` uses a prepared native agent and consumes quota.

## Native setup and login

Go 1.27.5+; native runtimes target Linux amd64/arm64. Live execution requires installed official binaries; Node and Python are unnecessary.

```sh
go run ./examples/setup -dir .runtime -providers codex -login codex
# On a machine without a browser:
go run ./examples/setup -dir .runtime -providers codex -login codex -headless
```

Or use `PrepareRuntime(dir)`, `InstallRuntime(ctx, dir, providers...)`, and `runtime.Login(ctx, provider, LoginOptions{})`. Prepare writes private metadata without downloading; Install verifies official artifact checksums and exact versions in staging before atomic promotion. Setup serializes concurrent installers and reuses verified binaries. Interrupted stages are discarded on the next setup. Unrelated directories and old adapter directories are rejected; choose a fresh directory for migration. Running agents never install or upgrade runtimes.

Antigravity executes through an authenticated repository-owned ACP WebSocket service around the pinned native CLI. Default execution owns a private loopback service; `SDKRuntime.AntigravityServer` borrows an independently managed service with server-owned credentials/state. See [Antigravity network deployment and limits](sdks/antigravity-server.md).

The reviewed bindings are **Codex 0.172.0**, **Claude Code 2.1.337**, **Antigravity CLI 1.5.28**, and **OpenCode 2.5.1**. [The manifest](bindings/manifest.json) records download URLs, checksums, protocol provenance, and capabilities. Login/configuration state persists under the runtime directory across workflow runs, but new agents always start new conversations. By default OpenCode uses a disposable private disk database per execution; retain its history with an explicitly selected [session log manager](sdks/session-logs.md). Native keyrings may remain shared by the OS user. Directory isolation is not an OS sandbox.

Login defaults to native subscription sign-in for Codex, Claude and Antigravity, and reuses cached credentials. OpenCode delegates authentication to its own integrations and reports unknown billing; explicit subscription/API guarantees and output schemas are rejected before model work. See [OpenCode setup and capabilities](sdks/opencode.md). Codex headless login uses device authorization; Antigravity uses its URL/code flow and needs an unlocked Linux Secret Service keyring with D-Bus. Claude's pinned login has no device-auth command: automatic mode uses native interactive login, and headless automation requires explicitly provisioning `CLAUDE_CODE_OAUTH_TOKEN` from native `setup-token`. The SDK delegates secret storage to native applications and does not provision secrets or change shell configuration. OpenCode initializes owned isolated executions through supported credential export/import, carrying credentials only through memory. Its normal execution transport is authenticated native HTTP/SSE. Set `SDKRuntime.OpenCodeServer` to borrow a pinned caller-managed endpoint; see [OpenCode ownership and capability limits](sdks/opencode.md).

Claude uses the repository-owned `universal-claude-stream-v1` WebSocket bridge around its pinned native SDK stream-json process. The default authenticated loopback service belongs to the SDK; `SDKRuntime.ClaudeServer` connects to an independent caller-managed `cmd/claude-server` service. This is an explicit wrapper, with no native `claude serve` claim or automatic replay. See [Claude service protocol and deployment](sdks/claude-server.md).

Set `AgentConfig.Billing` explicitly when choosing API billing and provide credentials through `SDKRuntime.Env` or the inherited environment. Codex, Claude and Antigravity default to subscription access. Conflicting subscription/API settings fail before work; API state is kept separately. The library never silently switches to API billing. Provider applications manage credential storage and renewal; cached authentication can still expire. See [authentication and compatibility](sdks/compatibility.md).

Codex uses the pinned app-server over WebSockets. It starts an authenticated
private loopback server per agent by default. Set
`SDKRuntime.CodexServer = agents.CodexServer{Endpoint: "ws://127.0.0.1:4500", BearerToken: token}`
to connect to a caller-managed server. Its owner controls native authentication,
private state and shutdown; remote endpoints require TLS and a bearer token.
There is no stdio fallback or automatic prompt replay. Upstream still labels
WebSocket transport experimental and unsupported. See [Codex connection and lifecycle](sdks/codex.md).


## Go tools and callbacks

```go
projectInfo := agents.Tool{
    Name: "project_info",
    Description: "Read project constraints",
    InputSchema: map[string]any{"type": "object", "additionalProperties": false},
    Execute: func(ctx context.Context, input json.RawMessage) (any, error) {
        return map[string]string{"language": "Go"}, ctx.Err()
    },
}
```

Register tools on `AgentConfig.Tools`. Each agent gets an authenticated loopback Go MCP endpoint. Each endpoint snapshots its ordered tool catalog and compiles validators once for concurrent invocation. Later changes to caller-owned definitions do not alter the admitted catalog. Self-contained JSON Schemas validate arguments before handlers execute; external schema downloads are rejected. Argument errors can identify a schema-owned top-level field and its numeric bound or expected type, without echoing submitted values. Other validation errors give generic schema guidance; arbitrary handler failures remain redacted MCP errors. Put important limits in tool descriptions too, because native tool presentations may omit schema constraints. Registered tools are an explicit capability grant; native permission policy can still affect when a harness calls them.

`OnQuestion(ctx, QuestionRequest)` handles typed questions from native Codex/Claude and the shared MCP `request_questions` tool. Render each question's text, header, options and optional preview. Return one `QuestionAnswer` per question, using its `QuestionID` and either selected `OptionIDs` or a `Text` pointer when `AllowFreeText` permits it. `MultiSelect` permits multiple option IDs. When `AllowNotes` is true, an optional `Notes` pointer can accompany selected option IDs; native Codex choices expose this capability. IDs are scoped to one callback: Codex question IDs retain native values; Claude question IDs and all native option IDs are host-generated because those native formats have no IDs. Shared MCP IDs retain the caller's values. Labels remain display/native answer values, separate from IDs.

Return `QuestionResponse{Canceled: true}` with no answers to cancel the whole request. Missing, duplicated or unknown answers/options, invalid cardinality and unsupported native forms fail explicitly. Cancellation sends a Codex RPC error or Claude denial; it does not necessarily stop the model's turn. Callbacks receive the active message context. Receiving Claude `control_cancel_request` or Codex `serverRequest/resolved` cancels the matching callback; message completion also cancels its callback context. The SDK rechecks that context after acquiring the serialized writer, immediately before calling the OS write, and skips the reply if canceled at that check. Later cancellation can race with the write and cannot retract it once started. Codex checks native thread/turn identity. Callbacks must honor cancellation: Go cannot forcibly stop arbitrary handler code.

Sensitive questions require both `OnQuestion` and `AllowSensitiveQuestions: true`; otherwise they are rejected before delivery. The SDK excludes question content, answers and callback errors from diagnostic events and spending records. Answers still reach the model, whose subsequent output can contain them. Keep your renderer, application logs and model-output handling appropriate for that content. See the [interactive question example](examples/questions/main.go) and [provider support](sdks/compatibility.md).

`OnInput(ctx, question)` continues to answer the shared `request_input` tool even when `OnQuestion` is configured. Native questions prefer `OnQuestion`; a single nonsensitive free-text question can fall back to `OnInput`. `OnApproval(ctx, ApprovalRequest)` separately returns `AllowOnce` or `Deny`. Questions never grant authorization. Unhandled approvals are denied. Native automatic permissions and hooks remain provider-specific; `AllowOnce` never saves a permanent grant.

Read loops keep running while callbacks execute. Tools and callbacks should honor cancellation. Arbitrary Go callback code cannot be forcibly terminated. `Options.OnEvent` receives task lifecycle, tool lifecycle, and approval-request events; it can run concurrently. Keep it quick and concurrency-safe; do not synchronously close or wait on the same agent from a callback. Raw native auth frames, stderr, provider errors, and tool arguments are excluded from SDK diagnostics/events. Your tool outputs and final model answers can contain whatever content your workflow supplies.

Each accepted message publishes exactly one `task.queued` event synchronously during submission, including while an earlier backend turn is blocked. Its callback runs outside SDK locks and finishes before that task can publish `task.started` or a terminal event, including cancellation. Callbacks can read `Status`, `DetailedStatus`, and `Results`. Rejected submissions publish no queue event and create no task or spending entry. A slow queue callback delays its submission and task execution without holding a native execution slot; callbacks for different tasks can overlap.

Go MCP `tool.call` and `tool.result` events include JSON `Data` with a host-generated `callId`, registered tool `name` (or `unknown`), `status` and safe `error` text. Calls rejected by input validation produce both events even though the handler does not run. Result statuses are `succeeded`, `invalid_arguments`, `handler_error` or `canceled`. Handler-only logs therefore do not count every model tool attempt; use these events for that accounting. Client request IDs, arguments, handler outputs and raw errors are excluded.

Common `Instructions` append developer guidance in Codex, select the coding preset plus appended instructions in Claude, use Antigravity's advertised ACP prompt-append extension, and add native ambient instructions in OpenCode. Native loops, compaction, built-in tools and native subagents remain in their harness. Load skills through provider filesystem/plugin mechanisms. Cross-provider handoffs pass explicit text/results. A crash or uncertain interruption fails the conversation; start a new agent explicitly. Work is never replayed automatically. `agent.Interrupt(ctx)` and `collaboration.Interrupt(ctx, workID)` provide capability-gated graceful control. Reuse requires confirmed settlement and the original Run return; [request acknowledgement alone is insufficient](sdks/interruption.md).

`Agent.NativeChildren()` and `native.child` events observe supported native child activity across parent-turn boundaries, with host IDs, explicit unknown attribution, and retained recovery snapshots. Child counters do not add ledger charges. Native concurrency and spending coverage vary; see [native child observation](sdks/native-children.md).

## Streaming output and native progress

Set `AgentConfig.StreamOutput: true` to receive native content through `Options.OnEvent`. The default emits no model content. Treat these opt-in events as an explicit content surface: model-authored text can repeat prompt secrets or tool results. Apply your own storage and display policy.

| Event type | JSON `Data` | Consumer action |
|---|---|---|
| `output.delta` | `OutputEvent`: `messageId`, `blockIndex`, `text`, `phase` | Append text to this message block |
| `output.message` | Same fields | Replace this block with the authoritative snapshot |
| `native.progress` | `NativeProgressEvent`: `id`, `kind`, `status` | Update the native operation's metadata |

Each native content/progress event in this table carries the existing task ID, agent name and provider. Message and operation IDs are host-generated, scoped to the task, and never native conversation IDs. Keep state by task, message and block; do not append a snapshot to accumulated deltas. Blocks are zero-based. Phases are `unknown`, `commentary`, `partial_answer` or `final_answer` when supplied by the provider. Multiple messages can belong to one task. `Wait` and `Result.Text` remain authoritative for the whole task; progress completion does not mean the task completed. Streaming also works with `OutputSchema`, but partial text is not validated JSON; only `Result.Structured` is validated.

| Pinned backend | Text events | Native progress |
|---|---|---|
| Codex 0.172.0 | Agent-message deltas and completed snapshots; native phases when available | Command, file change, MCP/dynamic tool, web search and compaction item lifecycle; MCP progress heartbeat |
| Claude Code 2.1.337 | Main-conversation text deltas and complete blocks, using `--include-partial-messages`; message/block identity retained | Tool starts, tool-progress heartbeats, and tool-result completion/failure; subagent content excluded |
| OpenCode 2.5.1 | Native main-session text deltas and authoritative ended snapshots | Native tool lifecycle metadata; reasoning, child output and tool bodies excluded |
| Antigravity CLI 1.5.28 | ACP text chunks; one synthetic message per task with a snapshot at successful completion | ACP tool-call and tool-call-update kind/status metadata |

Progress statuses normalize to `started`, `running`, `completed`, `failed`, `denied` or `unknown`. Kinds use a fixed allowlist: Codex `command`, `file_change`, `mcp_tool`, `tool`, `web_search`, `compaction`; Claude and OpenCode `tool`; Antigravity `read`, `edit`, `delete`, `move`, `search`, `execute`, `fetch`, `switch_mode`, `other`, with `tool` as its fallback. Providers can omit lifecycle frames; the SDK does not infer unreported completion. Native progress IDs are separate from Go MCP `tool.call` call IDs. Tool names, arguments, results, paths, arbitrary progress text, reasoning/thinking, raw errors, auth frames and stderr are excluded from these metadata events.

Native content delivery uses one worker per running native instance, preserving its event order while its parser continues consuming usage and replies. Pending content/progress is bounded to 256 events and 1 MiB of encoded `Data`, plus one in-flight callback. Exceeding either bound fails the task with `ErrStreamBackpressure`; a content callback panic returns `ErrStreamHandler` without its panic value. Both stop the uncertain native conversation. Cancellation and native failure can discard queued events; partial result text and available accounting are retained. Successful `Wait` waits for delivery to finish before returning.

Callbacks must return promptly and remain concurrency-safe. Lifecycle callbacks and HTTP Go-tool events captured during an active `Run` retain synchronous delivery. Native HTTP tool events identify the instance and available child identity, without an originating task or collaboration-work association; between-turn tool events use the asynchronous instance observer described in [Native child observation](sdks/native-children.md). Arbitrary Go callback code cannot be terminated. Cancellation releases task completion even if a content callback remains blocked; that failed native instance rejects later messages before creating another delivery worker. The one in-flight callback can finish after cancellation. Close the instance and start another only after addressing the blocked consumer. Do not synchronously close or wait on the same agent from its callback.

Run `go run ./examples/streaming` for an offline append/replacement demonstration, or add `-live -runtime .runtime -provider codex` for a prepared native agent. Live mode consumes quota.

## Diagnostic telemetry

For optional bounded export, explicitly install the [telemetry adapter](telemetry/README.md).
It projects metadata by default, isolates exporter latency, and leaves required
callback, channel, audit and accounting delivery unchanged. See the
[offline wiring example](examples/telemetry/main.go), including host-owned
collaboration output drains.

## Session logs

Set `Options.SessionLogManager` to store conversation content. Nil uses
`DiscardSessionLogManager`. `NewFileSessionLogManager` writes private SDK JSONL
logs beneath a required root; native archives are an explicit format selection
and are currently supported for OpenCode only. Managers can be shared by several
orchestrators. Agents close their own log handles before releasing backend state.

See [formats, selection, batching and error policy](sdks/session-logs.md).
Logging is separate from diagnostic events and does not enable resume/import.

## Structured output

Set `AgentConfig.OutputSchema` to request schema-constrained JSON for every message on that agent. The schema is copied and compiled during `New`. References resolve within the schema or the validator's bundled standard JSON Schema resources; network and file retrieval are disabled. Nil preserves ordinary text output. An empty schema object accepts any JSON value, subject to the native provider's schema restrictions.

```go
// In AgentConfig:
OutputSchema: map[string]any{
    "type": "object",
    "properties": map[string]any{"summary": map[string]any{"type": "string"}},
    "required": []string{"summary"},
    "additionalProperties": false,
},

// After a successful message:
result, err := team.Run(ctx, "reviewer", "Review the proposed change")
if err != nil { return err }
value, err := agents.DecodeStructured[struct {
    Summary string `json:"summary"`
}](result)
if err != nil { return err }
fmt.Println(value.Summary)
```

`Result.Structured` contains one locally validated JSON value, separate from `Result.Text`. It is serialized from the validated document: duplicate object members resolve to their last value, whitespace and key order may change, and numeric precision is preserved. Codex's text answer can itself be the JSON; Claude can return ordinary answer text alongside its `structured_output` result. Missing output, malformed JSON, or a schema mismatch returns `ErrInvalidStructuredOutput` and leaves `Structured` absent. Spending and text are retained, and a completed native conversation remains available for follow-ups after a local validation failure. Native execution failures and uncertain interruptions keep their existing conversation-failure behavior. Invalid schemas return `ErrInvalidOutputSchema`; decoding into an incompatible Go type returns `ErrDecodeStructuredOutput`, and decoding absent output returns `ErrNoStructuredOutput`. These errors do not echo model output values.

| Backend | Native constraint | Shared JSON validation |
|---|---|---|
| Codex 0.172.0 | `turn/start.outputSchema` | Final answer JSON |
| Claude Code 2.1.337 | `--json-schema` | Native `structured_output` field |
| Antigravity CLI 1.5.28 | No reviewed schema constraint | Requested schema rejected with `ErrUnsupportedOutputSchema` before model work |
| Custom `Backend` | Backend's responsibility | Set `Response.Structured`; the orchestrator validates it |

The native providers accept their own JSON Schema subsets; local schema validity does not guarantee that a provider accepts every schema. Native refusal remains an execution error. The SDK does not emulate native schema enforcement with prompt instructions. Shared `OutputSchema` and Codex's legacy `Native.turn.outputSchema` cannot both be set. The legacy native option still returns ordinary text without the shared validation/decoding contract. Structured data is excluded from SDK diagnostics and ledger records; explicitly returned text and JSON can contain workflow data.

Run `go run ./examples/structured` for an offline planner-to-reviewer JSON handoff. Its `-live -runtime .runtime` mode uses prepared Claude and Codex runtimes and consumes provider quota.

## Dollar accounting

`Options.Prices` supplies a `PriceBook` keyed by provider and exact model ID. Prices are USD per million tokens, with optional category prices. A `"*"` row is an explicit fallback tariff; there are no built-in market prices.

Each task records `estimatedUsd`, `knownEstimatedUsd`, `reportedUsd`, billing mode, disjoint token categories, applied prices, timestamps, status, and missing-data notes. Missing counters or prices leave estimates unknown. `chargedUsd` remains unknown. Subscription valuations and native estimates are **not invoices** or allocations of a subscription fee.

Cumulative usage baselines stay private to the agent. Codex uses full cumulative task deltas rather than last-model-call usage. Claude retains model-specific and reported native-subagent usage. Antigravity ACP context occupancy is not billable usage: token estimates stay unknown when no billable counters exist, while cumulative reported USD can yield deltas.

Every orchestrator gets an in-memory ledger. Use `OpenLedger(path)` for durable JSON lines, owned and closed by your program. Ledger write failures return alongside the model result while retaining in-memory evidence. `Ledger().Summary("")` covers all rows; `Summary("builder")` filters by name; `SummaryFor(SpendingFilter{RunID: team.RunID()})` isolates one workflow run. One process must own a ledger file; active work is not crash-recoverable.

### Spending admission

Set `Options.SpendingLimits` to limit admission within the current `team.RunID()`. A run limit covers every configured name; an entry in `Agents` covers all independent instances of that name, including replacement conversations. When both apply, each task must fit both allowances. Limits are copied by `New`; omitted scopes remain unlimited.

```go
limits := &agents.SpendingLimits{
    Run: &agents.SpendingLimit{
        LimitUSD: 5, ReservationUSD: 0.25,
        Valuation: agents.EstimatedValuation,
        UnknownCost: agents.DenyUnknownCost,
    },
    Agents: map[string]agents.SpendingLimit{
        "builder": {
            LimitUSD: 2, ReservationUSD: 0.25,
            Valuation: agents.EstimatedValuation,
            UnknownCost: agents.DenyUnknownCost,
        },
    },
}
// Supply limits as Options.SpendingLimits alongside Backend, Agents and Prices.
```

Each scope requires an explicit `Valuation`, `UnknownCost` policy and positive `ReservationUSD`. The reservation is your fixed forecast **per task in that scope**, in USD of the selected valuation. It is not a prediction made by the SDK. Choose it for your workload, including possible images, tools and native subagents; byte counts do not predict their cost. `EstimatedValuation` settles against the complete configured tariff estimate; `ReportedValuation` uses the native reported USD delta independently of token tariffs. No market prices are fetched. Limits can be zero to deny all new work; reservations must remain positive. Amounts round to 1e-12 USD, with decimal arithmetic for admission and settlement.

At execution admission, the SDK atomically reserves all applicable financial scopes and global/provider execution capacity. Accepted work that cannot fit its forecast is denied immediately, including when active reservations temporarily consume the allowance. It does not wait for those reservations to settle or automatically retry later. `errors.Is(err, agents.ErrBudgetExhausted)` identifies this outcome. Every accepted denial follows normal result and accounting completion. It uses ledger status `budget_denied` and event `task.budget_denied` unless cancellation arrives before terminal status selection. In that case cancellation takes precedence: the status/event are `cancelled`/`task.cancelled`, and the returned error preserves the budget-denial category. Rejected queue/content submissions still have no row. A limited task for which `Backend.Run` was never invoked has known zero estimated/reported value and the note `model_work_not_started`; it does not introduce unknown incurred spending. With limits unset, existing accounting and admission behavior is preserved.

Actual available valuation replaces the reservation before execution permits are released, even if the backend failed, output-schema validation failed, or the message was canceled. Slow or failed ledger writes cannot restore that allowance. When a valuation is incomplete, `DenyUnknownCost` preserves its known partial value and denies further admission with `ErrBudgetUnknownCost`. `ReserveUnknownCost` preserves the partial value and retains enough allowance that their sum is at least the original reservation. A partial value exceeding the reservation is retained in full. In both policies the settled total remains unknown; partial values and missing tariffs/counters never become a complete zero. Known actual costs can exceed forecasts and limits, exhausting later admission.

`team.SpendingEligibility("builder")` returns an owned advisory snapshot without starting a backend or reserving money. It includes the run/name scopes, a reason for denial, `SpentUSD` (nil for unknown), `KnownSpentUSD`, active `ReservedUSD`, uncertain `RetainedUSD`, `UnknownTasks` and the remaining `AvailableUSD` for admission. `AvailableUSD` is an allowance calculation, not a claim about remaining actual spending. A snapshot can become stale; actual admission always rechecks atomically. Extremely large aggregates that cannot fit `float64` set `AmountsOverflow`, saturate exposed lower bounds and leave `SpentUSD` nil. Internal admission arithmetic does not overflow.

These are valuation-based admission limits, **not strict charge caps**. Delayed/incomplete counters, actual costs above forecasts, concurrent in-flight work, native tools/subagents and subscription valuations limit accuracy. The policy does not stop already-running work when a budget is crossed. Message cancellation/`Close` retain available partial accounting and existing conversation-loss semantics; work is never replayed automatically. Canceling an interactive question alone does not end the model turn or release its reservation.

Policy state belongs to one orchestrator run, independently of ledger publication. Reusing/reopening a ledger retains completed accounting but starts a new allowance with a new `RunID`; historical rows and external `Ledger.Record` calls do not alter admission. Keep the ledger open until accepted work finishes. There is no recovery of active reservations after a crash. Existing cumulative SDK-turn deltas own reported parent/native-child usage once; recording a child total again would duplicate it. Visibility does not provide child-specific admission enforcement. Collaboration participant aliases, dedicated supervisor attribution and correlated parent/child recovery depend on [#21](https://github.com/dk-code-factory/universal-ai-sdk/issues/21); this API supplies base eligibility and configured-name limits without inventing that lifecycle.

## Examples and maintenance

```sh
go run ./examples/workflow   # Mixed providers; offline simulation by default.
go run ./examples/parallel
go run ./examples/queued     # Owned agent with queued follow-up work.
go test -race ./...
go vet ./...
./scripts/check-downstream.sh
go run ./cmd/bindings -report compatibility-report.json
```

Top-level tests run in parallel, with Go's default limits for concurrent tests
and packages. Tests that measure process-wide allocation or goroutine counts
run in isolated subprocesses. Subtests that share a fixture retain their ordering.
`go test -run '^TestTopLevelTestsUseParallel$' .` checks all repository test files,
including tests behind platform build tags. Add `t.Parallel()` near the start of
each top-level test. If a test changes process-wide state or measures process-wide
resources, isolate those assertions in a subprocess and keep its parent parallel;
`isolatedTestProcess(t)` in `parallel_process_test.go` provides this pattern.
CI runs this check before the full suite and reports the offending file and test
with instructions to fix it.
CI runs the root package, supporting packages and the 500-work checkpoint
capacity test on separate runners, using the latest stable Go release.

The [collaboration guide](docs/collaboration.md) explains channel ownership,
host work completion and borrowed-agent lifetime. The [offline collaboration
recipes](examples/collaboration/README.md) show Rooms, Connections and Pipelines
using deterministic backends, without credentials or provider services:

```sh
./scripts/check-collaboration-examples.sh
go test -count=1 -run '^TestPatternConformance$' ./collab
```

The shared suite uses persistent and bounded patterns with both tool preparation
orders. Discussion termination, host work completion and caller Agent closure are
separate steps.

See [examples](examples/README.md), [Codex](sdks/codex.md), [Claude](sdks/claude.md), [Antigravity](sdks/antigravity.md), [OpenCode](sdks/opencode.md), and [compatibility](sdks/compatibility.md). Install from GitHub with `go get github.com/dkropachev/universal-ai-sdk@main` and import `github.com/dkropachev/universal-ai-sdk`. Version tags provide stable module versions.

Fixture tests use native Go subprocesses and require no model service. Separate live tests require explicit per-provider opt-in and prepared authentication; they consume quota and verify prompt/tool/follow-up/approval/cleanup behavior. Weekly CI publishes upstream compatibility reports as artifacts without updating bindings. A version upgrade requires reviewed contract changes and passing tests. See [binding maintenance](bindings/README.md).

The former public session/resume types, session accessors, native protocol clients, and Node/Python runtime fields have been removed. Keep an owned agent object for follow-ups and use `Request.AgentID` in custom backends. Optional `BackendStarter` initializes resources; `BackendCloser.CloseAgent` releases resources by logical ID. `Backend.Run` retains its signature.

`BackendConfigurator` optionally supplies `DefaultBilling(provider)` and `ValidateAgentConfig(config)` during `New`. `SDKRuntime` implements it. A runtime decorator can forward both methods to preserve native billing defaults and early provider rejection. Explicit billing choices are preserved; backends without this interface keep unknown default billing and common validation. Configuration validation receives a copy, and its mutations are discarded. These methods must perform local checks only. Forward lifecycle methods (`BackendStarter`, `BackendCloser`), capabilities and content validation separately when the decorator supports them; configuration forwarding grants no native error-producer trust and does not unwrap the backend.

## Explicit collaboration checkpoints

Enable a bounded journal with `NewCheckpointCollaboration` and a non-nil
`CheckpointJournalOptions`. Content is off by default; choose each persisted
category explicitly. Capture returns an immutable coherent cut in memory.
A separate caller-owned `CheckpointStore` commits it and returns a durability
receipt. Admission, diagnostic events and outcomes do not establish durability.

The [checkpoint guide](docs/checkpoints.md) covers content choices, lineage/CAS,
pending and uncertain publication, exact confirmation, crash boundaries and
physical uncertainty. The [offline example](examples/collaboration/checkpoint)
shows running/post-Done capture, reopen and inert readback without credentials
or network access. See the [acceptance matrix](docs/checkpoint-acceptance.md) for
integrated compatibility and fault checks. Reading never resumes agents or
replays external effects.

## CI and releases

GitHub Actions runs formatting, unit/subprocess/race tests, vet, dependency checks and downstream compilation on pushes and pull requests. All workflows use only the latest stable Go release, including scheduled binding checks and releases. Keep this single-version policy for future workflow changes. The release workflow runs the authenticated Antigravity integration test after verification and before publication, using the encrypted `ANTIGRAVITY_KEYRING_B64` Actions secret. Missing credentials, expired authentication, and skipped live tests block publication. Ordinary push, pull-request, and manual CI runs require no provider credentials. See [Antigravity live CI setup](sdks/antigravity.md#live-ci).

Pushing a version tag such as `v0.1.0` runs the same checks before creating a GitHub release with Linux amd64/arm64 workflow examples and SHA-256 checksums. These packages do not include provider binaries or credentials; use the setup example to install the pinned runtimes. Go consumers import the library at the version tag. No release is created merely by pushing to `main`.

## Errors and capability discovery

Use `errors.Is(err, agents.ErrAuthenticationRequired)` for categories and `errors.As(err, &sdkError)` with `var sdkError *agents.Error` for safe provider/operation context. Categories include `ErrUnsupportedFeature`, `ErrUnavailable`, `ErrModelUnavailable` (also unavailable), `ErrProtocolFailure`, `ErrConversationLost`, `ErrBackpressure`, `ErrOwnershipConflict`, `ErrInterrupted`, `ErrBudgetExhausted`, `ErrBudgetUnknownCost` and `ErrNativeFailure`. Existing sentinels such as `ErrQueueFull`, `ErrUnsupportedContent`, `ErrUnsupportedOutputSchema` and question/stream errors still match. Wrapped `context.Canceled` and `context.DeadlineExceeded` remain usable. Task cancellation is interrupted; canceling a wait stops only that wait.

Native classification uses explicit fields in the [pinned error contracts](contracts/errors.md). Generic provider errors stay `ErrNativeFailure`; diagnostic text is never parsed for authentication or model availability. Native errors retain no raw frames, stderr or arbitrary payload through their unwrap chain. Custom backend errors retain their existing behavior.

```go
reviewed, err := agents.ReviewedCapabilities(agents.Antigravity) // pure, before setup
if err != nil {
    return err
}
images := reviewed.Lookup(agents.FeatureImages)
// images.Support describes the reviewed shared adapter.
// images.Availability is unknown until the peer advertises a value.
cached, err := agent.Capabilities() // cached observations; no native request
```

`SupportSupported`, `SupportUnsupported` and `SupportUnknown` describe the shared adapter. `AvailabilityAvailable`, `AvailabilityUnavailable` and `AvailabilityUnknown` independently describe cached runtime observations. For features gated by provider advertisements, an explicit false advertisement is unavailable and an absent advertisement is unknown. Check both fields. `Evidence` names the reviewed contract; `RuntimeEvidence` names the observed field. Unknown feature names return unknown. `BindingFeatures` preserves the native manifest's reviewed claims, including native features the shared adapter does not expose. Graceful interruption is supported by the reviewed Codex adapter through optional controls; Claude and Antigravity interruption and shared resume remain unsupported. Native history forks support the reviewed Codex and Claude adapters; see [native history forks](sdks/forks.md) for exact capability and ownership limits. See [graceful interruption and continuation](sdks/interruption.md) for exact settlement and ownership limits.

Snapshots are independent copies with a binding version, protocol, observation time and state. Static state is `reviewed`; initialized native state is `initialized`; an unusable native instance is `lost`. Existing ACP initialization supplies image/resource, HTTP MCP and instruction advertisements. Its requested model's membership in an explicitly returned session catalog is a separate observation; a missing catalog remains unknown, even if model selection succeeds. Catalog membership does not establish entitlement or guarantee model-level content support. Static `ReviewedCapabilities` snapshots report unknown availability. Codex and Claude do not advertise these shared feature booleans in their current initialization contracts, so availability for features gated by those advertisements remains unknown. Codex `FeatureInterrupt` and native history forks use pinned operation contracts rather than feature advertisements. Codex reports fork availability after initialization; Claude reports it after a successful source result establishes native history. This API does not submit a prompt to discover more information or refresh credentials/entitlements. Image/resource support covers only the [documented content subsets](#images-and-resources).

`SDKRuntime.Preflight(provider)` and `team.Preflight(configuredName)` query support before Start without installation, authentication or model work. `FeatureHTTPTools`, `FeatureHostCollaboration` and `FeatureCollaborationInvocation` distinguish ordinary HTTP tools, host coordination and privileged model invocation. All bundled adapters report the last as unsupported; custom backends without optional `BackendPreflight` claims remain unknown. See [collaboration preflight and the complete host-mediated flow](docs/collaboration-preflight.md).

`SDKRuntime.Capabilities(logicalAgentID)` reads the same cache and returns `ErrUnavailable` for missing or closed agents. Prefer `Agent.Capabilities()` to keep instance identity private. Custom backends can implement optional `BackendCapabilities`; existing backends compile unchanged and otherwise return an unknown snapshot. A closed agent returns `ErrClosed`, which also matches unavailable.

Recover explicitly: authenticate with `SDKRuntime.Login` when required; change unsupported input/configuration; check provider access for unavailable models or features; wait or reduce submissions after backpressure; resolve conflicting ownership/configuration before retrying initialization. A protocol failure, native interruption or lost conversation can leave execution uncertain. Inspect the outcome and start a new agent when appropriate. Conversation loss describes this SDK instance's inability to continue, not proof that a provider deleted persisted history. Accepted work is never replayed automatically; retries can duplicate effects.

### Correlate shared work

Every accepted message exposes its SDK instance `AgentID` on events, results,
and spending rows. It is the same ID as `Agent.Status().AgentID`, including when
two instances have the same configuration name. Native conversation IDs stay
private.

Use explicit per-message labels for collaboration work:

```go
handle, err := builder.MessageWithOptions(ctx, "Review the patch", agents.MessageOptions{
    Correlation: agents.Correlation{
        CollaborationID: "review-room",
        WorkID:          "patch-42",
        Participant:     "builder",
    },
})
```

Supply all three labels as valid UTF-8 together, or leave all empty for ordinary
messages. Invalid UTF-8 is rejected before acceptance so JSON persistence cannot
change the identity.
`Participant` is a caller-assigned stable alias. Reuse it on a replacement agent
while the SDK assigns a distinct `AgentID`; prior events and ledger rows retain
the original instance identity. These labels express attribution and grant no
ownership or permissions. Peer-delivery and supervisor code can submit turns
with the same work identity using this API; it does not create those patterns
or observe native child agents.

`MessageContentWithOptions(ctx, options, blocks...)` adds the same labels to an
ordered content message. Existing `Message`, `MessageContent`, `Run`, and
`Parallel` calls continue to work with empty collaboration labels. Backends
receive copied labels and the accepted `TaskID` in `Request`; event identity is
stamped by the SDK even if the backend supplies different labels.

`Agent.DetailedStatus().Tasks` and each row in `team.DetailedStatus().Agents`
contain independent snapshots of unfinished tasks, sorted by `TaskID`. Each task has its correlation
and a `State` of `queued`, `running`, or `finalizing`, consistent with the existing
queue counters. Completed tasks leave these snapshots; results and ledger rows
retain their historical attribution. The detailed methods return
`AgentDetails` and `WorkloadDetails`. Existing `Status()` methods and the
comparable `AgentStatus` value retain their original shapes and equality
semantics.

`Ledger.SummaryFor` accepts `AgentID` and embedded `Correlation` filters in
addition to name, run, and provider. Nonempty filters combine with AND; empty
fields match all values. For example:

```go
summary := team.Ledger().SummaryFor(agents.SpendingFilter{
    AgentID: builder.Status().AgentID,
    Correlation: agents.Correlation{CollaborationID: "review-room"},
})
```

Old ledger rows keep absent identity fields empty and unknown costs unknown.
A collaboration filter does not assign an identity to an old unlabelled row.

### Workspace isolation and cleanup

Each agent instance without an explicit `AgentConfig.Directory` automatically receives a private, empty workspace. `agent.Directory()` exposes its path. `agent.Close()` removes it after backend shutdown; `team.Close()` cleans remaining agents. Save wanted output before closing: automatic cleanup discards owned files and uncommitted changes. An explicit `Directory` stays caller-owned and is never automatically deleted.

Set `Options.WorkspaceManager` once to use `&agents.LocalWorkspaceManager{Root: "/workspaces", SourceDirectory: "/repos/project"}` for detached Git worktrees at source HEAD, or supply your own implementation of `WorkspaceManager` and `ManagedWorkspace`. The default root is a per-user directory under `os.TempDir()`. `Preserve: true` keeps local workspaces for inspection. Local allocation works with all bundled providers and recovers abandoned allocations on the next creation under the same root, while skipping live leases.

`PrepareWorkspace` remains available for caller-managed resources with explicit cleanup policies. Its optional provider-native creation contract is separate from automatic local allocation. Directory assignment is not an OS sandbox. See [workspace ownership, custom managers, and cleanup](sdks/workspaces.md).

### Borrow agents through collaboration channels

Collaboration operation handlers currently support trusted custom `Backend`
implementations that call prepared handlers directly with their SDK `Run` context.
The bundled `SDKRuntime` adapters do not verify the exact originating SDK work of
external native HTTP MCP calls. These collaboration calls are rejected before
host code runs, including during an active parent turn. Calls reaching a prepared
handler return `ErrCollaborationOrigin` (matching `ErrUnsupportedFeature`);
malformed inputs can fail earlier during schema validation. Ordinary native Go
tools remain usable.
The examples below require a trusted custom `backend`.

`NewCollaboration(ctx, options)` supplies a shared bounded lifecycle for host code
that assigns work to caller-started agents. Prepare collaboration tools before
starting each agent, then bind and attach an idle instance under a stable alias with `handle.Attach("builder", builder)`, then send `agents.Work` values on
the caller-owned `options.Work` channel. Each envelope carries `ID`, `Goal`,
`Assignee`, optional `Context`, and `Limits.Timeout`. An empty ID is generated by
the SDK. Participant aliases and work IDs must be valid UTF-8. A work ID is unique
within that collaboration, including completed work.

Sending an envelope only proposes work. Read `handle.Admissions()` for the separate
`WorkAdmission`: `Admitted` establishes acceptance, while `Err` explains rejection.
Accepted work appears in `handle.Snapshot()` before its receipt is published.
`handle.Outcomes()` carries one host-authoritative `WorkOutcome` per admitted item,
with `completed`, `failed`, or `cancelled` state and its original `Outcome`.
Available partial text, structured output and unknown spending remain intact.
The engine stamps collaboration/work/participant correlation and the borrowed
`AgentID`; actual native turns retain their own SDK `TaskID` and existing ledger
accounting. Work rejected before agent submission has no native task or ledger row.
A work error does not by itself fail the engine.

```go
// Install the generic bridge before startup. This callback returns a receipt;
// host code retains authority over work completion and delivery policy.
report := agents.CollaborationOperation{
    Name: "report",
    Description: "Submit a report to host policy.",
    InputSchema: map[string]any{
        "type": "object",
        "properties": map[string]any{"text": map[string]any{"type": "string", "maxLength": 4096}},
        "required": []string{"text"}, "additionalProperties": false,
    },
    Execute: func(ctx context.Context, sender agents.CollaborationInvocation, input json.RawMessage) (any, error) {
        return map[string]any{"received": true, "workId": sender.WorkID}, ctx.Err()
    },
}
bridge, err := agents.NewCollaborationBridge(report)
if err != nil { return err }
team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{
    "builder": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}},
}})
if err != nil { return err }
defer team.Close()
builder, err := team.Start(ctx, "builder")
if err != nil { return err }
defer builder.Close()

work := make(chan agents.Work, 1) // caller owns and bounds intake
handle, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{
    Work: work,
    MaxPending: 8,
    MaxWork: 100,
    WorkTimeout: time.Minute,
})
if err != nil { return err }
defer handle.Close()
if err := bridge.Bind(handle, "builder", builder); err != nil { return err }
if err := handle.Attach("builder", builder); err != nil { return err }

work <- agents.Work{ID: "patch-42", Goal: "Review the patch", Assignee: "builder"}
close(work) // finish intake; the engine drains admitted work

// Consume all SDK outputs together; streaming events may be frequent.
admissions, outcomes, events := handle.Admissions(), handle.Outcomes(), handle.Events()
for admissions != nil || outcomes != nil || events != nil {
    select {
    case receipt, ok := <-admissions:
        if !ok { admissions = nil; continue }
        if receipt.Err != nil { fmt.Println(receipt.WorkID, receipt.Err) }
    case outcome, ok := <-outcomes:
        if !ok { outcomes = nil; continue }
        fmt.Println(outcome.WorkID, outcome.State, outcome.Outcome.Result.Text)
    case event, ok := <-events:
        if !ok { events = nil; continue }
        fmt.Println(event.Type)
    }
}
<-handle.Done()
if err := handle.Err(); err != nil {
    // Snapshot retains every admitted terminal outcome, including outputs
    // that could not be delivered after a consumer stalled.
    snapshot := handle.Snapshot()
    fmt.Println(err, snapshot.Work)
}
```

The SDK reads intake directly; it has no hidden intake buffer. `MaxPending` bounds
admitted unfinished work and internal waiters (default 32). `MaxWork` bounds total
retained admissions (default 1024); completed entries remain available for recovery
until the handle is discarded. Reaching either bound rejects proposals with
`ErrWorkLimit`. `MaxParticipants` defaults to 32. Admission/outcome/event buffers
default to 32/32/128, configured with `AdmissionCapacity`, `OutcomeCapacity`, and
`EventCapacity`. All capacities must be positive or zero for defaults. Each work
item has a finite lifetime including agent queue and global/provider admission
waits: `WorkTimeout` defaults to five minutes; a work-specific timeout may shorten
that limit. A cancelled collaboration message still in its agent's queue is
removed and records its terminal outcome without waiting for an earlier native
turn; remaining turns retain their order. An already running turn must finish
cooperative cancellation and accounting so its partial result is preserved.
Coordination waits never reserve native execution capacity, including with global
concurrency one.

A full SDK output fails the collaboration with `ErrCollaborationOverflow`, stops
intake and cancels pending/running work. No output consumer is required for
shutdown: `Snapshot()` retains exactly one terminal outcome for every admitted
item. Channels may retain earlier buffered values and may omit later receipts,
events or outcomes after overflow; use the snapshot for recovery. Every output is
read-only, SDK-owned and closed exactly once before `Done()` closes. Returned
snapshots and result payloads are independent copies.

Closing the caller's work input stops admission and drains accepted work. A nil
work input stays idle until cancellation or `Close()`. The optional caller-owned
`Control` channel accepts `CollaborationControl{CancelWorkID: id}`; unknown or
already terminal IDs are harmless, and closing it only disables controls. The SDK
never closes either caller input. `Close()` and collaboration-context cancellation
stop intake and cancel unfinished work; racing sends may remain unreceived, so
producers should select on their context or `handle.Done()`. A receipt or snapshot,
not successful channel send, establishes admission. Repeated/concurrent `Close()`
calls wait for the same terminal accounting and output closure. `Done()` lets
callers apply their own wait deadline. Backends must honor cancellation and user
callbacks must return, as required by ordinary agent shutdown.

Attachment is exclusive across collaborations and rejects busy or closed agents
before collaboration work runs. Unrelated `Message`, content and attributed
submissions fail with `ErrAgentLeased` even if the labels match. These lease
conflicts match `ErrOwnershipConflict`; output and work-limit errors match
`ErrBackpressure`. `Detach(alias)` returns `ErrAgentBusy` while that participant
has unfinished admitted work, leaving its work and lease unchanged. After normal
settlement, successful detachment releases the lease without interrupting the
native conversation, and the borrowed agent can accept ordinary follow-ups.
Reattachment requires an idle instance. Use the same alias with a replacement
agent to preserve participant identity while prior snapshots retain the old
instance ID. External `Agent.Close()` cancels affected work and
releases its attachment. Collaboration detachment and closure never close a
borrowed agent. Shutdown and external agent closure still cancel unfinished
work. Native cancellation or failure can leave a conversation lost; detachment
does not repair it or replay work. Retain and explicitly close caller-owned
agents after use.

### FIFO and overlapping delivery

Set `Delivery` to select work activation and fair native delivery for both
`Work` and `AssignedWork`. With work liveness disabled, a nil `Delivery` preserves immediate controller
queuing, including original queued-task interruption and accounting. A nonnil
zero value selects overlap with `MaxActive=MaxPending`.

```go
options.Delivery = &agents.WorkDeliveryOptions{
    Mode: agents.WorkDeliveryFIFO, // one active work lifetime
}
// Or allow independent work to overlap:
options.Delivery = &agents.WorkDeliveryOptions{
    Mode: agents.WorkDeliveryOverlap, MaxActive: 4,
}
```

Submission, host admission, activation, announcement and native execution are
separate boundaries. `Snapshot().Delivery` retains an SDK admission sequence for
every admitted work, its activation sequence and phase, and original announcements
with exact participant/instance/assignment identity and content. Across concurrent
producers or work channels, committed SDK admission order defines FIFO. A successful
channel send does not establish admission. Announcement means acceptance of the
correlated initial task (`task.queued`), with its actual `TaskID` recorded before
user event callbacks; provider admission and `Backend.Run` may follow later.

FIFO activates one work at a time in admission order. It advances only after
host-authoritative terminal status **and** actual task accounting, routing,
submission and policy callbacks settle. Native answers, completion reports and
coordinator stop-discussion cannot release aggregate work. Legacy work retains
its native outcome, while its approved routing must also settle before the next
activation. A policy that keeps work pending intentionally holds its FIFO token
until cancellation or the original finite work deadline.

Overlap holds at most `MaxActive` active lifetimes under that same settlement
boundary; completed native answers can still hold tokens while policy or routing
remains pending. With configured delivery, `MaxPending` separately bounds admitted
work waiting for activation, and `MaxWork` bounds retained history. `MaxActive`
cannot exceed `MaxPending`; FIFO accepts only zero or one. Snapshots expose active,
pending and outstanding intent counts. Nil delivery retains the existing
`MaxPending` admission bound: legacy work releases that quota when its original
native outcome is published, while assigned work requires host-authoritative
settlement. With nil delivery, pending routes still appear in active recovery
lifetimes and must settle before shutdown, but do not delay new legacy activation;
`MaxActive` applies only to configured delivery.

Configured delivery rotates ready WorkIDs for each exact SDK instance, retaining
FIFO order within each work. At most one submitting or accepted unsettled native
task reaches that instance's controller. An available, continuously ready work
gets a selection within one rotation of other ready work after the preceding task
settles. This is a selection bound, without a wall-clock guarantee for a blocked
backend or callback. Instances dispatch independently through existing global and
provider admission. Policy/routing waits hold no execution permit; peer tools
return receipts without awaiting a recipient, including at global concurrency one.
Same-work inbox delivery keeps its existing exclusive claim; fallback and repair
turns use this common dispatcher with their original correlation and deadlines.

`MaxIntents` and `MaxIntentBytes` bound configured outstanding native intents and
their content (defaults 4096 and 16 MiB). Exhaustion fails with `ErrWorkLimit`,
stops intake, cancels obligations and retains terminal recovery records. Original
admission deadlines include FIFO and ready-queue waits. Cancellation observed by
the dispatcher before submission creates no task or ledger entry. Cancellation
can race with controller acceptance after that check; an accepted task still
settles and records accounting once, including known no-model spending under a
spending policy and unknown incurred usage. Cancellation invalidates ready intents
but holds an active token until real accepted work settles. Input closure drains pending work;
Close, overflow and external instance closure cancel it. Borrowed agents remain
caller-owned, and SDK shutdown never waits for output consumers. Native privileged
collaboration calls retain the documented provider-origin restrictions.

### Explicit work updates and liveness

Set `CollaborationOptions.WorkLiveness` to monitor each original assignee after
its initial `task.queued` announcement. FIFO waiting before that acceptance has
no inactivity baseline. Controller acceptance can precede provider execution;
a reminder or escalation does not prove the model has seen the work.

```go
options.WorkLiveness = &agents.WorkLivenessOptions{
    InactivityInterval: time.Minute,
    ResponseTimeout:   30 * time.Second,
    MaxPings:          3,
    Handler: func(ctx context.Context, stale agents.WorkEscalation) error {
        // Observe copied work/assignment identity and ping history.
        // Submit any desired status proposal through the ordinary host policy.
        return ctx.Err()
    },
}
```

Only a newly accepted explicit `progress`, `change`, or `completion` report from
the exact original assignee resets its baseline. The SDK validates the work,
assignment, instance, lease, epoch, revision and report key first. Duplicate
retries, rejected reports, supervisor/host proposals, peer traffic, native text,
and native answers do not reset it. Completion reports remain claims: the host
Go status policy still decides aggregate status. Assigned work can remain pending
after every original native turn has ended. Legacy `Work` has no assignment
report operation; it is monitored until its original native outcome, and its
ordinary output never becomes an explicit update.

Reminders use the common fair native-intent dispatcher and ordinary serialized
turn boundaries, with exact original work correlation. They do not interrupt an
active native turn or enter an unrelated work inbox. Enabling liveness with nil
`Delivery` also enables default bounded overlap delivery; an explicit `Delivery`
configuration continues to govern activation and fairness. Nil `WorkLiveness`
or `WorkLivenessOptions{Disabled: true}` leaves ordinary delivery unchanged.

One logical ping may await a report for an assignment generation. Reset and
response timeout invalidate a pending dispatch claim. A dispatch claim that
already won the race can still become an accepted native task: only an actual
`task.queued` event sets `WorkPingReceipt.Accepted` and `TaskID`. An accepted or
running old prompt cannot be unread. Its physical gate remains occupied until
its actual task and accounting settle, so an update cannot stack a second
physical reminder. Old results cannot reset the baseline. Only real accepted
tasks use the existing task/spending owner; timers and handlers create no ledger
entries. Cancellation preserves available partial results and unknown costs.

`WorkPingReceipts()` and `WorkEscalations()` are bounded SDK-owned outputs.
`Snapshot().WorkLiveness` retains independently copied baselines, generations,
logical/physical state, announcement and reminder task IDs, histories, deadlines,
and exhaustion reasons. As with other collaboration outputs, a full output fails
and cancels the collaboration; the snapshot remains available for recovery.

Defaults are one minute inactivity, thirty seconds per response and handler,
three lifetime pings and escalations per assignment, 64 retained history entries
per assignment, 32768 assignment records, 128 records per output and eight active
handlers. Zero fields select these defaults; negative bounds/durations reject.
Updates replenish no budget or original deadline. A clock jump performs at most
one reminder issuance or reminder-response timeout per assignment per wake,
without a catch-up burst. Handler timeouts are processed independently. `Clock`
uses the same synchronized, nondecreasing `CollaborationClock`/`CollaborationTimer`
contract as coordination; nil inherits the configured coordinator clock or Go
time. The engine selects one nearest liveness deadline timer.

Escalation observes missing explicit updates and never changes authoritative work
status or replaces an instance. Its optional handler runs outside SDK locks and
native permits, with copied input and exact generation checks. Handlers must
return on context cancellation. Timeout requests cancellation and records its
outcome once, but retains worker occupancy until the callback actually returns;
it does not abandon an unlimited series of goroutines. Status and final output
drain wait for actual tasks and handlers. Authoritative terminal status, shutdown,
external closure and successful release retire monitoring immediately. Failed
busy `Detach` preserves monitoring and ownership. Reusing an alias cannot inherit
the old instance's timer or authority. The native HTTP collaboration origin
restriction remains unchanged.

### Execution limits and spending eligibility

Set `CollaborationOptions.Limits` to add a shared lifetime budget across legacy
work, assignee announcements, peer fallback turns, participant corrections,
supervisor turns, supervisor schema retries, and liveness reminders. A nil
`Limits` preserves the existing configuration. Enabling limits selects bounded
native delivery when `Delivery` is nil; it does not enable liveness or install a
coordinator handler.

```go
clock, err := agents.NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
if err != nil { panic(err) }
options.Limits = &agents.CollaborationLimits{
    Clock: clock,
    MaxNativeAttempts: 12,
    MaxTotalNativeAttempts: 200,
    MaxClaimRecords: 400,
    MaxRepairsPerRoot: 2,
    WorkTimeout: 5 * time.Minute,
    CoordinationTimeout: 20 * time.Second,
}
// For deterministic tests, Advance publishes SDK time before returning.
if err := clock.Advance(time.Second); err != nil { panic(err) }
```

Zero count fields use 64 accepted attempts per work, 4096 per collaboration,
8192 retained attempt records, and eight repairs per original root. Existing
coordinator repair limits can narrow the root default. Zero durations inherit
the original owner; overlapping duration and repair bounds use the minimum.
Negative limits reject configuration. `WorkLimits` can narrow `Timeout`,
`MaxNativeAttempts` and `MaxRepairsPerRoot`; zero inherits, and widening rejects
that admission. Count overrides require a nonnil collaboration `Limits`.
`Snapshot().Limits.Effective` contains copied scalar bounds. Its `Capacities`
and `Timeouts` maps expose normalized bounds from the enabled original owners.
Request deadlines additionally narrow these timeout maxima to the original
remaining work/root lifetime.

| Bound | Admission owner and exhaustion behavior |
| --- | --- |
| Pending work, lifetime work history, participants, outputs | Existing `CollaborationOptions` capacities reject admission or fail output delivery with snapshot recovery. Caller input capacity stays caller-owned. |
| Active work and native queue/content | `WorkDeliveryOptions` controls activation and retained intents. FIFO pending time consumes the original work lifetime. Saturated activation waits; an exhausted intent/byte capacity fails clearly. |
| Accepted native attempts and claim history | `CollaborationLimits` reserves before outside-lock submission. Per-work exhaustion cancels that work; total-attempt or claim-history exhaustion stops the collaboration. |
| Repair attempts | Participant repaired-child admission and supervisor schema-retry admission each consume the same original root budget once. Exhaustion rejects that correction without approving it or completing host work. |
| Peer and coordinator queues, decisions, effects, bytes, workers, waits | `PeerOptions` and `CoordinatorOptions` remain the owners. Receipts return without waiting for another model; original deadlines cannot be refreshed by guidance or retries. |
| Supervisor pending/history/turns, prompt/response bytes, outputs | `SupervisorOptions` remains the owner, including turn timeout and local retry limits narrowed by the shared bounds. A separate supervisor Orchestrator keeps its own native concurrency and money domain. |
| Assignee reports, text, policy workers/results and wait | `AssignedWorkOptions` remains the owner. Host policy alone commits semantic work status. Expiry requests lifecycle cancellation and retains actual partial outcomes. |
| Reminder/escalation/history/output/handler bounds | `WorkLivenessOptions` remains the owner. Only an actual reminder task consumes a native attempt; timer ticks, reports and escalations do not. |
| Participant grants, audit history, view bytes and access lifetime | `ParticipantOptions` remains the owner; metadata or access observations create no model task or accounting row. |

An attempt is a controller-accepted task (`task.queued`), even if it is later
cancelled in the queue or denied spending before model invocation. Permission
to submit does not prove acceptance. Only proven nonacceptance refunds a
reservation; uncertain or accepted tasks retain their physical obligations
until actual settlement. Settlement does not replenish lifetime counts. Copied
attempt records bind the actual TaskID, exact AgentID/lease role, assignment and
work/root lineage. `CollaborationLimitError` identifies the affected work,
limit kind and scope and matches `ErrCollaborationLimit` and `ErrWorkLimit`.
Output overflow and original owner errors keep their existing categories.

All opted-in owners share one clock domain. Nil clocks inherit the explicitly
selected SDK manual clock, or the SDK real clock by default. Use the exact same
manual-clock pointer for explicit coordinator/liveness settings. Different
manual clocks, mixed explicit real/manual clocks, uninitialized manual clocks,
and arbitrary custom `Now`/`NewTimer` implementations reject construction with
`ErrCollaborationClock` when `Limits` is enabled. Disabled liveness ignores its
clock. Existing custom clocks remain supported when `Limits` is nil. Replace a
legacy test clock with `NewManualCollaborationClock` to test opted-in expiry.
The existing `CollaborationClock` interface is unchanged.

SDK manual `Advance` and final native authorization are synchronized. If an
advance to the original deadline completes first, no new native task can be
accepted from that permission, even if lifecycle processing or timer notification
is delayed. A permission that wins first can still produce a late accepted task;
its original identity, count and actual accounting remain retained. Original
work/root/turn/reminder deadlines never extend on reset or retry. A supplied
real parent context retains cancellation and contributes its remaining duration
once at admission, including when the SDK clock uses a distant epoch. Timers
request cancellation; a backend or callback must cooperate to finish.

The privileged Go query reads the actual current lease's financial owner:

```go
eligibility, err := collaboration.SpendingEligibility(agents.CollaborationEligibilityRequest{
    Participant: "builder", // use Role: "supervisor" for the separate role lease
    WorkID: "task-42",       // optional count/deadline view; no work money cap
})
if err != nil { return err }
fmt.Println(eligibility.AgentID, eligibility.Spending.RunID, eligibility.Spending.Agent)
fmt.Println(eligibility.Spending.Eligible, eligibility.Spending.NamedAgent)
```

The query captures the exact participant/role lease, reads its actual
Orchestrator outside collaboration locks, then rechecks that identity. A changed
lease returns stale instead of following a replacement. It reserves neither
money nor an attempt and installs no model tool. Known ineligible admissions
fail before a task is accepted. Actual execution still rechecks run/name scopes
atomically, so a later financial denial can consume an already accepted attempt
and records the controller's one known-no-model accounting result.

Run and configured-name allowances intersect; do not add them together.
Same-name replacements share the original Orchestrator's allowance. Separate
Orchestrators report distinct RunIDs. `SpentUSD == nil` remains unknown;
`KnownSpentUSD`, active reservations, uncertain retained remainder, available
admission allowance and overflow flags remain copied and explicit. The host's
`DenyUnknownCost` or `ReserveUnknownCost` policy controls subsequent admission.
Failed/cancelled participant and supervisor turns retain genuine partial data
and incurred accounting once. Filtered historical ledger totals do not become a
second remaining-money policy.

Observable autonomous native children consume no host attempt or work token and
create no extra ledger row. Authoritative cumulative parent cost 7 then 10
charges total 10, regardless of repeated child progress 3 or 500; child counters
are never added to that aggregate. Incomplete child coverage stays incomplete,
and missing usage/prices remain unknown. These limits bound host admissions;
they do not guarantee native-child concurrency, exhaustive child visibility, or
an invoice cap.

### Prepare and bind collaboration tools

Both construction orders use the same operation validation and authority checks
through the supported custom-backend path.
The agent-first example above installs `bridge.Tool()` before startup, creates a
collaboration, then calls `bridge.Bind(handle, alias, agent)` and `handle.Attach`.
The bridge advertises one tool named `collaboration` with a fixed envelope:
`{"operation":"report","input":{"text":"review ready"}}`. It rejects unknown
or duplicate envelope fields, unknown operations, invalid operation inputs and
spoofed sender fields. Define 1–64 operations before constructing the bridge.
Their names, schemas and callbacks remain fixed; descriptions should explain
input limits because the generic native schema cannot display every operation's
constraints. Host instructions should describe available operation names.

For collaboration-first construction, build ordinary tools from the existing
handle and install them before starting the instance:

```go
tools, err := handle.Tools("builder", report)
if err != nil { return err }
preboundTeam, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{
    "builder": {Provider: agents.Codex, Tools: tools},
}})
if err != nil { return err }
defer preboundTeam.Close()
preboundBuilder, err := preboundTeam.Start(ctx, "builder")
if err != nil { return err }
defer preboundBuilder.Close()
// The generated collaboration_report tool takes {"text":"review ready"}.
if err := handle.Attach("builder", preboundBuilder); err != nil { return err }
```

Use one complete collaboration operation catalog per instance, alongside any
ordinary Go tools. Generated tools carry opaque `Tool.CollaborationBinding`
metadata; install them intact. Changing their name, description or schema fails
startup. A named agent configuration may start multiple instances: wrappers and
bindings belong to each exact `AgentID`. Bind each generic instance explicitly;
binding one instance does not prepare another same-name instance. Bind rejects
busy, leased or closed instances and bridges not installed on that instance.
Attachment rejects absent tools, unbound bridges and mismatched collaborations
or aliases with `ErrCollaborationTools`, which matches `ErrOwnershipConflict`.
It never adds native tools to an unprepared running agent.

`CollaborationInvocation` supplies infrastructure-owned collaboration, work,
participant, instance and task identity, plus membership and grant revisions.
Public message correlation, model arguments and caller context keys cannot
supply sender authority. Supported direct custom-backend calls check the exact
active instance/task, current membership and current host grants. Detached or
replaced membership cannot reuse an earlier execution context. Operations run
outside SDK locks and should return receipts promptly, honor cancellation and
leave routing/work-status decisions to host policy. There is no public peer-send API or public pattern composition here.
Custom backends invoke the prepared `Request.Agent.Tools` handlers with their
`Run` context; reconstructing an unrelated context cannot supply SDK authority.
A custom backend must preserve this trust boundary rather than hand its `Run`
context to native/background callers with unverified origin.

External HTTP calls have explicitly unknown originating work in these adapters.
They never inherit the active parent's collaboration execution stamp. A bearer
endpoint token proves endpoint access, not main/child identity or original work.
Even native thread/session identity or an asserted `_meta` field cannot supply
that proof. Current Codex, Claude and Antigravity adapters therefore reject
HTTP collaboration-operation calls. Calls reaching the prepared handler receive
the safe provenance error; malformed inputs can fail earlier during schema
validation. Attachment checks preparation but does not promise native origin
support. This limitation concerns privileged collaboration dispatch, not native
MCP or background-task capability. No operation is attributed to later work or a replacement membership
by guessing from when its HTTP request arrives.

Installing the catalog initially approves its operations. Host code can call
`handle.SetToolGrants(alias, "report")` to restrict or restore a subset of those
installed names, or call it with no names to revoke all. Unknown names fail
without changing grants. Grants remain restricted after detach/rebind/reattach.
The authorization state lock is the dispatch boundary: revocation or release
that wins first rejects the call. A call authorized first may complete with its
original identity and revisions; revocation requests cancellation of its callback
context. Go code cannot be forcibly stopped. Public busy detach leaves active
work and its tool authority unchanged; shutdown and external closure cancel them.
Host operations requiring a later side-effect admission point must check their
captured revision there as part of their own transactional policy.

Binding, grants and detachment never change advertised names, descriptions or
schemas, so they do not invalidate a prompt cache through tool-definition changes.
Changing definitions requires a newly prepared replacement instance and can
invalidate the native provider's prompt cache; this API does not promise cache
retention across definition changes.

### Host-reviewed peer routing

Set `CollaborationOptions.Peers` to enable bounded peer proposals, decisions and
receipts. Install `CollaborationPeerOperation()` through `handle.Tools(alias,
operation)` or `NewCollaborationBridge(operation)` before starting agents. Both
construction orders keep the advertised schema fixed. These operations require a
trusted custom `Backend` invoking the installed tool with its original `Run`
context. Bundled native HTTP tools return `ErrCollaborationOrigin`: endpoint
credentials, model arguments and an active parent turn do not establish the
originating work or native-child authority. Ordinary Go tools keep their contract.

The fixed peer operation accepts either:

```json
{"action":"propose","key":"review-1","recipients":["reviewer"],"content":"Please check the result."}
```

or `{"action":"receive"}`. A proposal may use `"group":"reviewers"` instead
of `recipients`. Host code configures groups with
`handle.SetPeerGroup("reviewers", "reviewer", "tester")`. Group membership does
not grant routing approval. Sender, instance, task and work identity are stamped
by the SDK; identity fields in arguments are rejected. A repeated key within the
same work, participant and instance returns the original proposal receipt when
its content and targets match; conflicting retries return `ErrPeerConflict`.

Read `handle.PeerProposals()` and send host decisions on the caller-owned
`PeerOptions.Decisions` input. For example, approving a directed proposal uses
its exact candidate aliases and a current room revision:

```go
proposal := <-handle.PeerProposals()
decisions <- agents.PeerDecision{
    ID:         "decision-1",
    ProposalID: proposal.ProposalID,
    WorkID:     proposal.WorkID,
    Kind:       "approve",
    Revision:   handle.Snapshot().Peers.Revision,
    Recipients: []string{"reviewer"},
}
```

Use `reject` without recipients or replacement content, or `redirect` with exact
recipients and nonempty replacement content. An approval must match the frozen
candidate set and current group membership. Stale room revisions, changed grants,
wrong work IDs, detached instances and invalid recipients have no routing effect.
After a group change, host code must explicitly review the current snapshot and
redirect if it wants a different recipient set. An identical decision ID/payload
is idempotent; a conflicting retry is recorded without repeating effects.
Decisions govern delivery; they never finalize authoritative work status.

Peer tools return immediately with proposal receipts and eligible inbox messages.
They never wait for policy or another model and never acquire another execution
slot. Delivery accepted during an active turn can appear at the next peer-tool
boundary for the same work. If the turn ends first, the SDK queues one follow-up
turn. A recipient busy with different work receives a separate queued turn, so
accounting keeps the correct work identity. Ordinary tool output is unchanged;
there is no immediate native interruption or speaker scheduler. Eligible
instances can execute native turns concurrently within configured global and
provider concurrency limits. Each instance runs one native turn at a time. With
global concurrency one, native execution is serialized while peer receipts and
coordination continue without another execution permit or deadlocking peer calls.

`PeerReceipts()` distinguishes approval and terminal routing results. Tool inbox
delivery means a payload was returned through the tool, not that a model read or
understood it. Follow-up turn results preserve partial output and accounting;
inbox delivery uses the existing turn's accounting without creating another
ledger entry. `Snapshot().Peers` retains copied proposals, decision attempts,
redirections, immutable recipient instances, delivery IDs, modes, task IDs and
terminal outcomes. Receipt/output loss does not erase these records or make a
retry a new delivery. Optional native-child observation for an approved recipient
turn retains the original work ID and the recipient's exact task, instance and
alias. Detached or replaced leases cannot admit those old events into a new
membership. Child observation never grants peer-operation authority.

Proposal lifetimes are bounded by `PeerOptions.Timeout` and the original work
lifetime. Pending routing can outlive the original conversation outcome without
rewriting that outcome. `CancelWorkID` still cancels those routes after the
original turn finishes. Nil decision input causes expiry; closing it rejects
pending proposals and disables further proposals. Closing work input drains
accepted work and routing. Close, cancellation and external agent closure settle
routing and release borrowed agents without closing them automatically. Detach
returns `ErrAgentBusy` while the participant owns unsettled peer routing.

Peer keys, work IDs, aliases and group names used for routing are limited to
256 UTF-8 bytes. Peer options bound pending and lifetime proposals, pending deliveries, recipients,
content/reason bytes, retained decision attempts and SDK outputs. Saturation fails
the collaboration explicitly with `ErrCollaborationOverflow`, cancels unfinished
work and retains accepted terminal records in its snapshot. Oversized host input
is rejected before retention. Read outputs or recover through the snapshot;
submission and proposal receipts are separate from host approval. Caller inputs
remain caller-owned, and SDK outputs close exactly once before `Done` closes.

### Transactional code coordinator

Set `CollaborationOptions.Coordinator` with `Peers` enabled and
`PeerOptions.Decisions` nil to use typed code decisions for peer and state
proposals. Read `CoordinatorRequests()` and `CoordinatorResults()`; in this mode
`PeerProposals()` returns nil. The SDK uses its internal admission hook, so no
component competes with callers to receive another component's output. Legacy
`Work` input remains direct host admission.

```go
decisions := make(chan agents.CoordinatorDecision, 16) // caller-owned
handle, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{
    Work: work,
    Peers: &agents.PeerOptions{},
    Coordinator: &agents.CoordinatorOptions{Decisions: decisions},
})
if err != nil { return err }
// Prepare both operations before starting agents, through Tools or a bridge.
bridge, err := agents.NewCollaborationBridge(
    agents.CollaborationPeerOperation(),
    agents.CollaborationCoordinatorOperation(),
)
if err != nil { return err }
// After host code inspects a request and approves its exact recipients:
request := <-handle.CoordinatorRequests()
decisions <- agents.CoordinatorDecision{
    ID: "approval-1", RequestID: request.ID,
    ProposalID: request.Proposal.ProposalID, WorkID: request.Proposal.WorkID,
    Kind: "accept", Revision: request.Revision,
    Recipients: []string{"reviewer"},
}
```

Each copied request includes SDK-stamped source/work/task/instance attribution,
root and parent request IDs, attempt number, finite decision/root deadlines,
participant metadata and relevant room/work snapshots. Metadata stored through
these ports is coordinator-visible data and grants no authority. Requests do not
expose native conversation IDs or private agent configuration. Both tool
construction orders and the trusted custom-backend origin requirement described
above apply; bundled external native HTTP calls remain unsupported.

Decisions use these variants:

- `accept` fixes the peer proposal's original content and exact candidate aliases.
- `redirect` records explicit recipient aliases and replacement `Content`.
- `reject` terminates the proposal without state or routing effects.
- `update` commits explicit host-selected state effects for a state proposal.
- `revise` supplies bounded `Guidance` to the original author and allows a repair.
- `stop` ends peer discussion for that work, cancels its routing and prevents new
  proposals. It does not finalize the work outcome or close borrowed agents.

`accept`, `redirect` and `update` can atomically apply `CoordinatorEffects`:
full metadata replacements, group membership, installed-operation grant subsets,
and idle participant attachment/detachment. An attachment needs a host-supplied
prepared `Agent`; model JSON cannot provide that capability. Busy membership
changes, dangling groups, conflicting effects and unknown grants reject the
complete transaction. Routing to a newly attached participant requires a later
explicit proposal. Removing a routed recipient or the source in the same
transaction is rejected. Rejection, revision guidance and stop permit no
accompanying state effects.

A transaction checks its exact `CoordinatorRevision`, source authority, current
leases/grants, deadlines and delivery capacity before applying anything. Group
routing uses the staged approved group view and exact recorded instances.
Metadata, membership, groups, grants and delivery claims become visible together,
or application state is unchanged; failed decision attempts remain in the audit
history. Successful commit precedes asynchronous native delivery. A later native
failure retains the committed state and actual partial results/accounting rather
than replaying or redirecting the delivery.

Grant effects additionally require `CoordinatorOptions.ValidateGrants`. This pure
Go authorization callback receives copied request/decision values, runs outside
SDK locks and native slots, and must honor cancellation. A missing callback or
host denial grants nothing. After the callback, the SDK rechecks the complete
read set before commit. Call `InvalidateCoordinatorPolicy()` when external host
policy changes to invalidate outstanding revisions and validation. Native tool
definitions stay fixed; a grant needing different tools requires explicit agent
replacement. The callback is not an external side-effect transaction.

The fixed `coordinate` operation accepts a state proposal such as:

```json
{"action":"state","key":"role-1","effects":{"metadata":[{"participant":"reviewer","values":{"role":"reviewer"}}]}}
```

After a host `revise` decision, the original author can repair through the same
operation using `{"action":"repair","key":"repair-1","request":"original-request-id","content":"corrected message","recipients":["reviewer"]}`.
Guidance reaches that author through an eligible same-work peer inbox boundary
or one ordinary serialized follow-up turn, with `PeerDelivery.Purpose` set to
`repair`. Its SDK-stamped `PeerDelivery.Repair.RequestID` supplies the repair
argument; the same descriptor carries root/parent IDs, attempt and repair/root
deadlines on both inbox and native-turn paths. Guidance content remains plain
text. Tools always return bounded receipts immediately. Each child request
retains its original root deadline, author identity and guidance lineage; it
cannot reset the repair budget. The repair has SDK-stamped current task identity,
not a coordinator-supplied author stamp. Follow-up turns use ordinary provider,
concurrency and spending admission/accounting once.

`CoordinatorOptions` bounds requests/results, validation workers, effects,
metadata bytes, each input/request view's bytes, decision history, repair attempts
and wait time. Retained request views are also bounded by proposal count; the
aggregate recovery snapshot can exceed the per-view byte limit. Peer limits bound
the shared routing history and root lifetime. An identical
decision ID/payload returns the original result without repeating effects; a
changed retry conflicts. Invalid or stale decisions never approve, and a repair
beyond its budget returns `ErrCoordinatorRepair`. The root still expires under
its original deadline. Nil decision input expires; closed input explicitly
rejects pending requests. Close, cancellation and abandoned/full outputs cancel
coordination and preserve terminal records in `Snapshot().Coordinator` and
`Snapshot().Peers`, without waiting for readers. Already accepted native intents
settle before ownership release and output closure. SDK outputs close once;
caller inputs remain caller-owned. A `CollaborationClock` can supply deterministic
timers for coordination tests. There is no default speaker scheduler or implicit
approval on timeout or coordinator failure.
Native history forks require an exact idle, unleased source and explicit caller authorization. The child is independently caller-owned, uses fresh tool bindings, and retains SDK-only ancestry. Unsupported providers and cross-provider requests never replay history. Inherited cumulative cost starts unknown. See [native history forks](sdks/forks.md) for capabilities, ownership, provider limits and optional backend contracts.

### Dedicated supervisor agent

Configure `CoordinatorOutputSchema()` on a separate agent before `Start`, then
borrow that idle instance with `AttachSupervisor`. The initial attachment must
precede the first coordinator request. Leave `CoordinatorOptions.Decisions` nil;
the agent adapter and a code decision input cannot both own that policy.

```go
team, err := agents.New(agents.Options{
    Concurrency: 1,
    Agents: map[string]agents.AgentConfig{
        "supervisor": {Provider: agents.Codex,
            OutputSchema: agents.CoordinatorOutputSchema()},
    },
})
if err != nil { return err }
supervisor, err := team.Start(ctx, "supervisor")
if err != nil { return err }
// handle was created with Peers and Coordinator enabled.
err = handle.AttachSupervisor("coordinator", supervisor, agents.SupervisorOptions{
    MaxPending: 8, MaxTurns: 64, MaxRepairs: 1, TurnTimeout: 20 * time.Second,
    AllowStatusSuggestions: true,
})
if err != nil { return err }
// Drain the bounded output concurrently with work, or recover copied records
// from handle.Snapshot().Supervisor after cancellation or overflow.
for result := range handle.SupervisorResults() {
    // Turns contain real task outcomes; Decision is the original C3 receipt.
    _ = result
}
```

The supervisor receives a copied `SupervisorRequest` and returns a
`SupervisorResponse` through `Result.Structured`. It must echo the exact version,
request/root/parent/proposal/work IDs, attempt, deadlines and revision. Plain text
JSON is never a fallback. The stable schema accepts all six coordinator variants
and pure-data effects. `SupervisorOptions.Candidates` maps opaque membership
candidate keys to caller-prepared agents; model output contains no agent pointer.
Effects still use the original atomic coordinator transaction, current lease and
revision checks, participant visibility and host grant authorization. Grants
cannot install tools. Stale output is rejected without refreshing its authority.

The role has an exclusive lease distinct from participant membership. It cannot
use participant collaboration tools, even if those tools were prepared on its
agent. Ordinary tools and schema remain unchanged. Every turn, including a schema
repair, uses ordinary agent queues, provider/global concurrency and spending
admission, with actual collaboration/work/alias/instance/task attribution and one
ledger entry. Use the same `Orchestrator` as participants to share those limits;
separate orchestrators retain separate scheduling and budget domains. Proposal
tools return their receipts immediately, so concurrency one can yield the source
slot before starting a supervisor. Decision and host-policy waits use no native
slot. Configured work delivery includes supervisor processing and accepted status
policies in its physical settlement boundary.

Options bound pending requests, retained requests, submission attempts, attempts
per root, repairs, prompt/response bytes, result capacity and lifetime. Zero values
use the documented finite defaults. Queueing and repairs share the admission
deadline, which never exceeds the original C3 deadline. The schema also bounds
strings, arrays and maps. An oversized prompt fails explicitly rather than
dropping authority-relevant fields; response checks occur after the backend
returns. Only local schema/envelope failures after successful native execution
can receive bounded repair. Native failure, cancellation, closure or timeout
never approves effects; actual partial output and unknown cost remain recorded.

An optional status suggestion has its own receipt in `SupervisorResult.Status`.
It requires `AllowStatusSuggestions` and assigned work with a Go `StatusPolicy`.
The SDK stamps it as a non-assignee supervisor report with a fresh role ID/epoch
and actual task identity. Only that host policy may commit aggregate status.
`StatusResult` in the recovery snapshot and `WorkStatusResults()` retain the final
policy result separately from the C3 decision. A successful routing decision can
therefore coexist with a rejected status suggestion.

Idle `DetachSupervisor()` releases the borrowed agent without closing it. The
same handle may reattach it under a fresh epoch; old requests, tasks and native
child origins gain no new authority. History and turn budgets survive
reattachment, and result capacity must stay unchanged. Detach remains busy during
queued turns, decision recording or accepted status policy calls. Close, external
agent closure and output overflow cancel pending work and retain actual accepted
tasks until settlement; snapshots preserve terminal records and outputs close
once. Optional trusted-backend native child observation requires exact SDK task
provenance. Bundled native HTTP collaboration-tool provenance limits remain
unchanged.

### Participant metadata and scoped host access

Enable `CollaborationOptions.Participants` alongside `Peers` and `Coordinator`
for revisioned metadata patches, group proposals, approved discovery, restricted
self updates and scoped host access. Install `CollaborationParticipantOperation()`
before startup through either `handle.Tools` or `NewCollaborationBridge`, alongside
any peer/coordinator operations the participant needs. These operations require
the trusted custom-backend `Run` context; bundled native HTTP origins remain
unsupported. Preparing or approving policy never changes advertised tool schemas.

```go
policy := &agents.ParticipantOptions{
    MetadataVisibility: map[string]agents.ParticipantVisibility{
        "role":   {Participants: true, Coordinator: true},
        "status": {Self: true, Coordinator: true},
        "notes":  {Groups: []string{"reviewers"}},
    },
    GroupVisibility: map[string]agents.ParticipantVisibility{
        "reviewers": {Coordinator: true},
    },
    SelfUpdates: map[string]agents.RestrictedSelfUpdatePolicy{
        "builder": {
            Keys: []string{"status"}, MaxValueBytes: 128,
            MaxUses: 4, MaxLifetime: time.Minute,
        },
    },
}
// Include Participants: policy in CollaborationOptions before starting agents.
_ = policy
```

The fixed participant tool accepts `discover`, `propose` and `self_update`.
`discover` returns a copied `ParticipantView` and exact `CoordinatorRevision`.
A `propose` request contains a key, that revision, and typed `CoordinatorEffects`:
`patches` set/delete exact string metadata keys, `groups` replace approved group
membership, `access` requests a scoped host capability, and `selfUpdates` asks
for a restricted delegation. For example:

```json
{"action":"propose","key":"status-1","revision":{"Peer":{"Membership":3,"Groups":0,"Grants":"<copy from discover>"},"State":0},"effects":{"patches":[{"participant":"builder","set":{"status":"reviewing"}}]}}
```

The key is scoped to action, source work, participant and exact instance. Exact
retries retain the original receipt, including its state; changed payloads conflict.
A proposal's receipt stays `proposed` after approval, rejection or expiry; read
fresh discovery records or result ports for current status. A successful restricted
self-update retains its `updated` receipt without consuming another permit use.
A proposal receipt means admission only. Host code submits an explicit `update` decision with approved
`Effects`; the existing all-or-none coordinator transaction applies them. A
concurrent patch, group change or policy update makes delayed revisions stale.
The SDK never merges a stale patch automatically. A key in both `set` and `delete`
rejects the entire patch. Role, permission and grant metadata remain ordinary data.

Optional metadata and group membership default to host-only. Visibility can allow
the configured coordinator audience, self, all approved participants, exact aliases
or current approved groups. Discovery, coordinator request/result ports,
`CoordinatorView()` and their historical records use the same projection. Port
records are immutable views authorized when published, including buffered records;
use a fresh view before forwarding data after a policy change. Hidden
keys/values, group member lists, proposed patches and host error details are omitted.
History is reprojected under current authorization; already delivered data cannot
be retracted. `Redacted` marks incomplete coordinator request views. `Snapshot()`
is privileged host Go recovery/audit access and retains complete original requests,
effects, decisions and grant history; do not pass it to a model. Host code must use
those originals when reviewing a redacted request. A model-supplied coordinator
label grants no privilege. `SetParticipantPolicy` replaces host policy, invalidates
pending decision revisions and revokes outstanding grants/delegations.

Restricted self updates default to denied. Host `SelfUpdates` defines the maximum
key/action/value/use/lifetime envelope; a coordinator `SelfUpdates` effect may issue
only a narrower finite permit. The source obtains its SDK permit ID in discovery,
then supplies it with a `self_update` patch and fresh revision. The permit is bound
to the exact participant instance and work. It cannot alter grants, visibility,
policy, group membership, another participant or authoritative work status. Mixed
allowed/forbidden patches fail completely. Expiry, policy/grant revocation,
replacement, source work cancellation and closure invalidate the permit.

Wrap an installed host operation with `ScopedCollaborationOperation` to enforce a
canonical resource/action scope at actual callback admission:

```go
read, err := agents.ScopedCollaborationOperation(agents.CollaborationOperation{
    Name: "read_document", Description: "Read an approved document",
    InputSchema: map[string]any{"type": "object", "additionalProperties": false},
    Execute: func(ctx context.Context, sender agents.CollaborationInvocation, input json.RawMessage) (any, error) {
        // If preparation or waiting occurred, check again immediately before
        // admitting the resource operation. Honor cancellation throughout.
        if err := agents.CheckCollaborationAccess(ctx); err != nil { return nil, err }
        return "host-provided document", nil
    },
}, agents.HostAccessScope{Resource: "document:one", Action: "read"})
if err != nil { return err }
// Install read before Start. Initially enabled catalog names still need scope approval.
_ = read
```

A `HostAccessRequest` names the target, installed scoped operation, exact resource,
allowed actions and finite `ExpiresAt`. `CoordinatorOptions.ValidateGrants` must
approve the complete copied decision outside SDK locks; a missing validator,
denial, error, timeout or stale policy has no grant effect. Validation holds no
native slot. The transaction rechecks source authority, revisions and expiry after
acquiring its complete controller read set. Effective grants are work/instance
scoped, bound to the host policy/catalog epochs, and retained with issuance, use,
revocation and expiry history in `Snapshot().ParticipantPolicy`. Call
`InvalidateCoordinatorPolicy` before relying on an external resource/policy change,
or `RevokeHostAccess` to cancel one grant. Expiry is checked on each admission even
before its timer runs. Revocation/expiry cancels admitted callback contexts; Go
callbacks and external resource adapters must cooperate with cancellation.

Scopes apply only to wrapped collaboration host operations. They do not authorize
native built-ins or ordinary unwrapped Go tools. Static resource/action bindings
are chosen by host code, not interpreted as filesystem paths or wildcard rights.
Unknown operations or requests requiring different tool definitions return
`ErrReplacementRequired`; the host must explicitly prepare a replacement instance.
The SDK neither replaces the instance nor changes its toolset automatically.
External filesystem/cloud transactions remain the host adapter's responsibility;
a successful scope check does not make an external side effect atomic with SDK
memory or retract an operation already admitted by that resource.

Participant limits bound grant/permit count, audit history, view bytes and access
lifetime in addition to coordinator effect/payload/worker limits. Grant lifetime
cannot exceed its original work/root deadline. Complete terminal audit capacity is
reserved before issuing capabilities. Unrecoverable history/output overflow fails
the collaboration and retains terminal recovery records; oversized discovery fails
explicitly rather than silently truncating. Tools never wait for coordinator/model
replies. Existing cancellation, input ownership, borrowed-agent leases, serialized
native turns and exactly-once work/accounting settlement remain in force.
### Multi-assignee work and host-controlled status

Use the additive `CollaborationOptions.AssignedWork` input for work that needs
aggregate status. Legacy `Work` keeps its single-assignee behavior. Every aggregate
admission requires a caller-supplied Go `StatusPolicy`; missing policy returns
`ErrWorkStatusPolicy` before any native task is accepted. Prepare
`CollaborationWorkOperation()` before starting every assignee or assignment-based supervisor, using
ordinary `handle.Tools` or a `NewCollaborationBridge`. Both construction orders
use the same fixed schema and trusted custom-backend origin checks. Bundled native
HTTP collaboration operations remain unsupported with `ErrCollaborationOrigin`.

```go
assigned := make(chan agents.AssignedWork, 16) // caller-owned
proposals := make(chan agents.WorkStatusProposal, 16)
handle, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{
    AssignedWork: &agents.AssignedWorkOptions{
        Work: assigned, Proposals: proposals,
        StatusPolicy: func(ctx context.Context, report agents.WorkReport,
            snapshot agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
            decision := agents.WorkStatusDecision{Revision: snapshot.Revision}
            // This application's Go evidence check is the only success authority.
            if report.Host && report.Proposal.Content == "checks passed" {
                decision.Status = agents.WorkCompleted
            }
            return decision, ctx.Err()
        },
    },
})
if err != nil { return err }
// Prepare CollaborationWorkOperation, start and attach "builder" and "reviewer".
assigned <- agents.AssignedWork{
    ID: "change-42", Goal: "Implement and verify the requested change",
    Assignments: []agents.WorkAssignment{
        {Participant: "builder", Responsibility: "Implement the change"},
        {Participant: "reviewer", Responsibility: "Review the result", Supervisor: true},
    },
}
admission := <-handle.AssignedAdmissions()
if !admission.Admitted { return admission.Err }
// Later, host code may submit evidence against the current exact revision.
view := handle.Snapshot().AssignedWork[0]
proposals <- agents.WorkStatusProposal{
    WorkID: view.WorkID, Revision: view.Revision,
    Key: "verification-1", Kind: "completion", Content: "checks passed",
}
result := <-handle.WorkStatusResults() // policy result; inspect Err/State
_ = result
outcome := <-handle.AssignedOutcomes() // authoritative status AND actual settlement
_ = outcome
```

Each original assignment gets a stable SDK-generated `AssignmentID`, epoch and
exact instance identity. Its initial prompt announces the work ID, goal,
responsibilities and fixed `work` tool. `inspect` returns only that assignment's
ID/epoch, responsibility, aggregate status and current revision. `progress`,
`change` and `completion` require `assignmentId`, `epoch`, exact `revision`, an
idempotency `key` and bounded `content`; they return immediately. Reports use
infrastructure-owned participant, instance and actual task attribution. Knowing
another assignment ID or retaining a completed turn's context grants no authority.
An identical retry returns its receipt; changing its payload conflicts. Refresh
with `inspect` before a new proposal after a stale response.

`Snapshot().AssignedWork` keeps immutable individual reports, original native
outcomes and aggregate status separately. Supervisor reports have the same lack
of status authority as participant reports. Native answers, peer delivery and
coordinator `stop` do not complete aggregate work. There is no default voting,
unanimity, quorum or coordinator-agent completion algorithm. `StatusPolicy` runs
on copied synchronized host snapshots outside SDK locks and native execution
slots; it must honor cancellation. Its decision must name the evaluated revision.
The SDK rechecks work and room revisions, all assignment leases and legal
transitions at commit. An error, timeout or stale result never approves status.
An empty decision status retains the current status; `in_progress` and terminal
`completed`, `failed`, or `cancelled` are explicit policy choices.

Terminal status commits once and requests cancellation of unfinished execution
and routing. Explicit caller cancellation, context/lifetime limits, external
agent closure and collaboration shutdown can cancel unfinished work; they never
infer success or overwrite a committed terminal status. `Settled` stays false
until original tasks, accepted peer/repair/supervisor turns, supervisor result
processing and policy callbacks actually
return. `AssignedOutcomes()` publishes once after that settlement and retains
actual partial results and unknown spending. The aggregate itself adds no ledger
row. `InterruptAssignment(ctx, workID, assignmentID)` targets only that assignment's
original accepted message, including failed submission; peer/repair turns cannot
replace the target. Legacy `Interrupt(ctx, workID)` continues to target legacy Work.

Assigned work shares the collaboration's ID namespace, `MaxWork`, `MaxPending`,
`WorkTimeout`, admission/outcome capacities and exclusive borrowed-agent leases.
Assigned options additionally bound assignments, reports per work, text bytes,
policy workers, policy-call time and status-result output. An overflow fails the
collaboration, cancels unfinished obligations and preserves terminal recovery
snapshots. Status results and snapshots are privileged Go data; the model-facing
inspect/receipt projection excludes other reports, native results and host-policy
diagnostics. Coordinator work requests include the aggregate status and copied
individual assignment/native evidence, using the current participant audience projector and
SDK-owned error classifications; host snapshots and outcomes retain raw errors.
Report receipt retries preserve known SDK error categories while omitting private
policy reasons and error text. Caller inputs stay open; SDK outputs close once
before `Done`. Closing all configured work inputs drains admitted work under its
original deadline,
including work awaiting policy after every native answer. Detach stays busy until
all obligations for the participant settle, and never closes borrowed agents.


### Work dependencies and ownership

Caller-controlled participant replacement uses the existing coordinator and work-ownership transaction owners. Configure `Core().EnableReplacements` before work, approve the exact profile/material before the caller factory runs, then validate the actual prepared idle candidate. The alias and all live assignments transfer together; accepted old tasks/effects keep their original identity and require physical settlement plus exact host reconciliation before a separate fresh continuation. Agents, workspaces and native context remain caller-owned. See the [replacement recipe and limits](docs/participant-replacement.md).

Set `CollaborationOptions.WorkOwnership` to enable bounded dependencies and
revisioned responsibility slots. `Work.Dependencies` and
`AssignedWork.Dependencies` declare prerequisite IDs; omitted `Dependent` means
the admitted work, and zero `Condition` means `WorkDependencyCompleted`.
Conditions combine completed, failed, and cancelled host terminal states. Every
condition also requires actual native, route, policy, and callback settlement.
Admitted host callbacks remain physical obligations for both legacy `Work` and
assigned generations, even after their native task returns.
Native answers and participant reports alone cannot satisfy an edge. Unknown
prerequisites remain blocked under the dependent's original work deadline. A
settled prerequisite with an unacceptable status cancels the dependent. Graph
admission rejects cycles, self edges, duplicates, conflicting conditions, and
capacity violations atomically, including cycles through forward references.
Dependencies cannot change after activation. FIFO chooses the oldest eligible
work, so a blocked dependent holds no native permit or activation token needed
by its later prerequisite.

Ordinary assignments remain owned on admission. To declare an unowned slot,
leave `Participant` empty and supply `Claimable: true` and a finite `Candidates`
list of attached, prepared aliases. Unowned work consumes bounded registry
capacity and no native task. Each slot has a stable `AssignmentID`; ownership
changes advance its `Epoch` and retain the old immutable generation in
`AssignedWorkSnapshot.History`. Snapshot flags distinguish unowned, blocked
continuation, and retired generations. Multiple slots remain independent.

Use `ApplyWorkTransaction` with a stable ID, the exact
`Snapshot().WorkOwnership.Revision`, and exact work revision/slot epoch.
`WorkOwnershipChange.Kind` is `claim`, `reassign`, or `continue`. Direct
transactions require `WorkOwnershipOptions.Validate`; absence denies them. The
validator receives copied input outside SDK locks and must honor cancellation.
The SDK rechecks its complete room, membership, grant, graph, work, delivery,
report, and effect read set before committing, including admission and return of
unwrapped host callbacks, retained coordinator validators, and physical liveness
callbacks. Fixed SDK protocol helpers hand their requests to the
existing policy and routing owners under the same registry lock. Identical
completed retries return the original receipt; conflicting payloads and stale revisions fail without
partial effects. In-flight identical retries return a conflict until the original
receipt exists. Call `InvalidateWorkOwnershipPolicy` after an external host
ownership-policy change to revoke outstanding validation read sets. C3 decisions can combine dependency/ownership effects with
routing and state effects; their complete decision requires `ValidateGrants`.
Fixed tools submit proposals, and never approve their own ownership.

Reassignment changes responsibility among existing attached Agents. It does not
replace an Agent or change its native conversation. Old reports, TaskIDs,
partial results, costs, and routing recipients retain their original attribution.
Unclaimed old intents lose permission through the same final acceptance guard
used by limits and liveness, including when both are disabled. Claimed or
accepted tasks retain their actual `Wait` and accounting obligations. Recovery
`Executions` distinguishes pending invalidation, claimed submission, acceptance,
and physical settlement. Definite rejection by every submitting owner can record
`not_started` automatically; a fresh explicit continuation is still required.
`InterruptAssignment` retains its original epoch-one
target; `InterruptAssignmentEpoch` requires an exact retained generation.

Any potentially started old execution creates an explicit unresolved fence.
Reassignment supplies fresh content and cannot automatically replay an old turn,
route, or external effect. A successor continuation requires both actual old
physical settlement and a privileged `WorkReconciliation` against exact work and
fence revisions, followed by a separate `continue` transaction with new content.
A disposition records the host's external knowledge/fencing; it cannot establish
native settlement, approve aggregate completion, or reset a limit. Cancellation
and Close drain real obligations while keeping unresolved history inspectable;
they do not wait indefinitely for semantic reconciliation.

Scoped host operations can call `RunCollaborationEffect` immediately before their
external resource transaction. It binds an opaque genuine Run/grant/assignment
to a canonical operation/resource/action and stable key, retains callback
occupancy, and rejects duplicate keys or retired authority. The callback returns
`not_started`, `completed`, `failed`, or `unresolved`; errors remain unresolved
unless the operation definitely did not start. The host still owns resource
idempotency, exclusion, and rollback. Arbitrary native built-ins and unwrapped
tools have no portable rollback proof and remain conservatively uncertain.

Claims, reassignment, and reconciliation preserve original work/root deadlines,
accepted-attempt counts, repair history, liveness lifetime budgets, and financial
owners. A successor's liveness timer arms only when its new initial task is
actually queued. Old accepted pings keep their physical gate until settlement.
The existing controller/workload remains the sole spending and ledger owner.
All graph, transaction, generation, fence, effect, and validation capacities are
finite; overflow stops new intake and retains recovery state. Both prebound
tools and an installed-before-start generic bridge use these same boundaries.

### Persistent and bounded rooms

The public `collab` package composes the common collaboration engine with required
membership, canonical prepared tools, coordinator readiness and host-controlled
AssignedWork status. Both entry points return live outputs immediately:

```go
import "github.com/dkropachev/universal-ai-sdk/collab"

room, err := collab.NewRoom(ctx, collab.RoomOptions{
    Work: workInput, Control: controlInput,
    Required: []collab.ParticipantRequirement{{Participant: "builder"}, {Participant: "reviewer"}},
    Collaboration: agents.CollaborationOptions{
        Coordinator: &agents.CoordinatorOptions{Decisions: decisions},
        AssignedWork: &agents.AssignedWorkOptions{StatusPolicy: hostStatusPolicy},
    },
})
// Handle err. Install room.Tools(alias) before Agent.Start, then room.Attach.
// Or prepare a generic bridge first and explicitly Bind before Attach.
_ = room
_ = err
```

`collab.RunRoom` accepts the same RoomOptions plus positive MaxAdmittedWork and
MaxElapsed. The committed count cap seals intake without consuming buffered extras;
accepted work keeps progressing. The absolute elapsed deadline cancels unfinished
work. Native answers never finalize room work: host status and actual settlement
are both required. Close releases borrowed Agents without closing them. Core()
exposes the same profile-bearing engine for common extensions and recovery. See
[room configuration, ownership and limits](docs/rooms.md).

### Two-agent connections

`collab.NewConnection` and bounded `collab.RunConnection` use the same engine
with an immutable pair of participant aliases. Each AssignedWork supplies both
responsibilities. Directed exchange routes only to the other participant.
Optional `ReviewRevise` adds exact-artifact reviewer evidence and host-requested
original-author child revisions, with finite `MaxRevisions`. Native answers and
agreement remain pending until the caller's Go status policy decides completion.
See [connection setup, review/revise and lifetime](docs/connections.md).

### Typed stage pipelines

`collab.NewPipeline` and bounded `collab.RunPipeline` execute an immutable compiled
DAG through the same collaboration engine. Each typed input owns one WorkID and
activation. Exact stage assignments, Go transforms, explicit branch/join policies,
host stage acceptance and source physical seals control dependency release.
Native answers never finalize stage or root status. Repeated participant aliases
retain distinct assignment authority. `PipelineOptions.StatusPolicy` receives
`PipelineWorkReport` and `PipelineWorkSnapshot`, and returns a
`PipelineStatusDecision`. `PipelineSnapshot()` exposes copied graph history while
legacy assigned-work structs keep their existing layouts. See [pipeline configuration, policy,
accounting and lifecycle](docs/pipelines.md).
