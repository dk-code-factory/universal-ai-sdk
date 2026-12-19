# OpenCode binding

The adapter controls unmodified **OpenCode 2.5.1** with ACP 1 over stdio. Each
agent owns one native process, its private server, and a fresh session. Messages
use the shared FIFO queue and global/provider concurrency limits. Closing an
agent releases its process group and authenticated Go MCP endpoint. New agents
start new conversations; failed or uncertain work is never replayed.

```go
team, err := agents.New(agents.Options{
    Backend: &agents.SDKRuntime{Directory: "/path/to/private-runtime"},
    Agents: map[string]agents.AgentConfig{
        "researcher": {
            Provider: agents.OpenCode,
            Model: "provider/model",
            Instructions: "Use the supplied tools to inspect the repository.",
        },
    },
})
```

Model IDs are native `provider/model` selections. Availability depends on native
plugins and configured integrations. Requested models and `Native.agent` must
appear in `session/new.configOptions`; the SDK selects them with
`session/set_config_option` before sending a prompt. `Native.agent` is the only
reviewed native option. Omitting it retains the directory's default primary agent.
Provider tools, skills, compaction and plugins stay in OpenCode.

## Installation and authentication

```sh
go run ./examples/setup -dir .runtime -providers opencode -login opencode
```

Installation verifies official release SHA-256 digests and the exact version on
Linux amd64/arm64. Native updates, automatic sharing and automations are disabled
in adapter configuration. `Login` reuses native connection metadata or runs
`opencode auth login --standalone` with the caller's terminal streams. Headless
login requires a configured integration. Agent startup uses native
`auth export --standalone` and
`auth import --standalone` to seed a disposable execution database, carrying
credentials only through memory. It never copies a credential store into a log.
A cached connection does not guarantee model entitlement
or that credentials remain valid.

Authentication probes also own their standalone process groups. Probe deadlines
and inherited output pipes are bounded, and descendants are terminated even
when the CLI exits successfully.

OpenCode login/configuration state lives below `Directory/state/opencode`. Each
agent receives separate data, cache and transient-state directories plus an
ordinary disk-backed database beneath an owned `executions/agent-*` directory.
Persistent configuration still applies. Execution storage is removed after the
final session-log flush/export and owned process shutdown. Login commands use a
private standalone server; ACP starts its own private server independently of
the user's background service.
Project configuration and native plugins still apply. Overrides for
`OPENCODE_CONFIG_DIR`, `OPENCODE_CONFIG`, `OPENCODE_CONFIG_CONTENT`,
`OPENCODE_TEST_HOME` and `OPENCODE_DB` are rejected. This is state isolation,
not an OS sandbox.

OpenCode can route work through several integrations and payment arrangements.
Billing defaults to `UnknownBilling`. Explicit `API` or `Subscription` requests
return `ErrUnsupportedFeature` before setup or model work because ACP cannot
enforce those guarantees. Configure intended credentials and models in the
private native environment. Estimates do not establish charged amounts.

## Instructions, tools and content

`Instructions` is written verbatim to a private temporary file and appended using
native ambient-instruction configuration. It does not replace the coding preset.
The file is removed on startup failure or close. Project and managed instructions
can still apply.

Go tools use negotiated authenticated HTTP MCP, local JSON Schema validation and
shared lifecycle events. Registered tools grant capabilities; native permissions
can still ask for approval. `OnApproval` answers `session/request_permission`
using only `allow_once` or `reject_once` options. Unhandled requests are denied;
permanent permission options are never selected. Native rules and plugins can
authorize tools without a callback. Consult the directory's OpenCode permissions
when configuring unattended execution. Tools retain the workflow user's OS
privileges.

Text, embedded images and embedded resources use negotiated ACP capabilities.
Resource links and binary resources with identifying `data:` URIs are rejected.
Text must precede images and binary resources; interleaved text is rejected before
submission because the native prompt builder groups text before attachments.
Text resources carry supplied text; accepted binary resources become data URLs
in the pinned native implementation. `StreamOutput`
emits main-session answer text and tool progress metadata. Thinking, other-session
updates, projected child updates and tool result bodies are excluded from answer
text. Shared MCP input
and typed questions work; native form elicitation is not advertised by this
adapter. Native-child observation, history forks and resume are unsupported by
the shared adapter, even where native operations are advertised.

## Output, cancellation and accounting

OpenCode 2.5.1's conversation protocols expose no schema-constrained output
option. `OutputSchema` returns `ErrUnsupportedOutputSchema` before setup or model
work. A text instruction is not treated as constrained output.

Hard context cancellation closes the connection and leaves the conversation
unusable. Explicit `Interrupt` sends `session/cancel` after writing the prompt.
The notification is not a settlement receipt: reuse requires the original
prompt's `cancelled` or `end_turn` result, drained updates, and completed backend
Run. Missing settlement, timeout, protocol failure or stream-delivery failure
leaves the conversation uncertain and unusable. Pending callbacks are canceled
at message completion and cannot answer a later message.

Prompt results report parent-turn input, output, reasoning and cache tokens.
Reasoning is added to output once. Context `used`/`size` is never billable usage.
Available partial answers and cost updates survive native failure. Native USD
snapshots already include child costs; private baselines produce task deltas
without adding children again. Missing or decreasing snapshots leave the delta
unknown; a missing snapshot also breaks the next delta's baseline. Parent token
counters cannot establish complete child/model/tool coverage, so `EstimatedUSD`
stays unknown even with prices. Known parent valuations remain available in
`KnownEstimatedUSD`; `ChargedUSD` stays unknown.

Deterministic subprocess tests contact no model. Separately run the live
conversation smoke test against a prepared private runtime with intentionally
configured credentials; it consumes model quota:

```sh
UNIVERSAL_OPENCODE_LIVE=1 \
UNIVERSAL_OPENCODE_RUNTIME=/absolute/path/to/.runtime \
UNIVERSAL_OPENCODE_MODEL=provider/model \
go test -run '^TestOpenCodeLiveSmoke$' -count=1 .
```

Pinned evidence is in [`contracts/opencode/2.5.1`](../contracts/opencode/2.5.1).

## Shared-provider conformance

Select `Provider: agents.OpenCode` through the ordinary `AgentConfig`; the SDK
never replaces it with Codex, Claude or Antigravity. Inspect
`ReviewedCapabilities(agents.OpenCode)` before startup and `agent.Capabilities()`
for cached negotiation afterward. A supported adapter feature does not establish
credentials, model entitlement or successful live execution. Consumers that
require unsupported features must keep their own `provider_unavailable` gate;
this repository does not enable or modify external workflow gates.

The deterministic subprocess suite exercises these contracts without credentials
or model requests. Existing shared conformance tests additionally cover the queue,
JSON Schema validator, tool events and ledger implementation used by this provider.

| Requirement | Implementation | Deterministic evidence |
| --- | --- | --- |
| Pinned setup and authentication | Verified runtime installation, native login metadata, memory-only credential export/import | `TestOpenCodeCostGapAndNegotiation`, `TestOpenCodeAuthProbeOwnsStandaloneDescendants` (Linux), `TestOpenCodeSessionLogFailureAndCancellationCleanup` |
| Fresh private sessions, FIFO, concurrency, outcomes and cleanup | Per-agent ACP process/session and disposable execution database; shared admission and ledger | `TestOpenCodeLifecycleToolsAndAccounting`, `TestOpenCodeFIFOAndProviderConcurrency`, `TestOpenCodeSessionLogExportAndIsolation` |
| Queued and active cancellation, shutdown and explicit recovery | Pending cancellation never submits a prompt; hard cancellation loses the conversation; recovery requires a new agent | `TestOpenCodeInterruptionAndQueuedCancellation`, `TestOpenCodeActiveCancellationAccountingAndExplicitRecovery` |
| Graceful settlement and uncertain interruption | `session/cancel` followed by original prompt completion, drained updates and backend return; no replay on uncertainty | `TestOpenCodeInterruptionAndQueuedCancellation`, `TestOpenCodeHardCancellationAndUncertainInterruption` |
| Authenticated Go tools, local argument validation, events and callbacks | Bearer-protected HTTP MCP; shared JSON validation; allow-once/deny approvals and shared input/questions | `TestOpenCodeLifecycleToolsAndAccounting`, `TestOpenCodeToolAuthenticationInputAndApprovalDenial`, `TestMCPRejectedAttemptsHaveSafeFeedbackAndCorrelatedEvents`, `TestMCPQuestionsCompatibilityAndContentIsolation` |
| Structured output | Unsupported by this binding: explicit `ErrUnsupportedOutputSchema` before runtime setup or model submission | `TestOpenCodeRejectsUnsupportedBeforeSetup` |
| Task identity, partial accounting, unknown costs and child coverage | One ledger row per accepted task; native USD deltas include children; parent tokens do not imply complete estimates or charged costs | `TestOpenCodeCheckpointAccounting`, `TestOpenCodeActiveCancellationAccountingAndExplicitRecovery`, `TestOpenCodeFailurePreservesPartialAndPoisonsConversation`, `TestOpenCodeCostGapAndNegotiation`, `TestOpenCodeNativeCostResetAndChildCoverage` |

Run the provider suite with `go test -race -run '^TestOpenCode' -count=1 .`.
`TestOpenCodeLiveSmoke` is skipped unless explicitly enabled as above; offline
conformance does not certify live credentials or entitlement. This acceptance
scope uses ACP. Migration to the native network API remains tracked separately
in [issue #168](https://github.com/dk-code-factory/universal-ai-sdk/issues/168).

## Retained logs

All providers can use the [shared SDK JSONL recorder](session-logs.md). OpenCode
also supports native session archives through `SessionLogNative`, using
`opencode session export <owned-session-id> --standalone` against the same
execution environment while ACP remains active. Only the session export is
retained, never the complete database or credential store. Scheduled exports
coalesce dirty history; close attempts the final archive before removing
execution storage. Archives may contain an unfinished turn. Export failures
preserve the previous archive and never cause model replay or change settled
native conversation state. Saving an archive does not enable SDK resume/import.

[Shared server support](session-log-followups.md) requires a separate native
HTTP/event transport implementation; this adapter continues to use ACP.
