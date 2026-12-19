# OpenCode binding

OpenCode **2.5.1** executes through its native HTTP JSON API and authenticated SSE
feed. The SDK never falls back to ACP or another provider. The exact source pin is
[`d98c6c183c72d0f9aa66108721b2a27c04936df2`](https://github.com/anomalyco/opencode/tree/d98c6c183c72d0f9aa66108721b2a27c04936df2).
The [binding contract](../contracts/opencode/2.5.1/binding-contract.json) maps every
operation to official source. The [selected official OpenAPI schemas](../contracts/opencode/2.5.1/native-api.openapi.json)
are copied without field substitutions from that revision. Current unversioned
[API documentation](https://opencode.ai/docs/build/api) is navigation guidance;
the pinned source and schemas govern this adapter. Selected native routes,
including events, wait, model catalog, MCP registration and archives, are
experimental upstream and may change without compatibility guarantees.

```go
runtime := &agents.SDKRuntime{Directory: "/path/to/private-runtime"}
team, err := agents.New(agents.Options{
    Backend: runtime,
    Agents: map[string]agents.AgentConfig{
        "researcher": {
            Provider: agents.OpenCode,
            Model: "provider/model", // optional native #variant suffix
            Instructions: "Use the supplied tools to inspect the repository.",
        },
    },
})
```

Each `Start` creates a fresh private session. Messages retain the shared FIFO
queue, task identity, ledger, global/provider concurrency limits and cleanup.
OpenCode retains its coding harness, project configuration, plugins, skills,
compaction, native tools and native subagents. `Native.agent` is the reviewed
native option. Explicit model and agent selections must appear in the native
location catalog snapshot; a snapshot can precede plugin settlement, so an
unavailable selection fails startup without submitting a prompt. Catalog
membership does not prove credentials, entitlement or model media support.

## Ownership and authentication

The default owns one private server and disposable execution database per agent:
`opencode serve --stdio --hostname 127.0.0.1 --port 0`. The pinned CLI prints a
JSON `{url}` readiness line and uses stdin lifetime control. The SDK sets a
random `OPENCODE_PASSWORD`, checks authenticated `GET /api/info` for version
`2.5.1`, and subscribes to `/api/event` through its `server.connected` boundary
before creating a session. Every HTTP and SSE request uses native Basic
authentication with username `opencode`. Redirects and environment proxy routing
are disabled. Closing terminates the owned process group and removes execution
storage after the final archive attempt.

```sh
go run ./examples/setup -dir .runtime -providers opencode -login opencode
```

Installation verifies official SHA-256 digests and exact versions on Linux
amd64/arm64. Login uses persistent private state below `Directory/state/opencode`.
`auth list --format json --standalone` inspects connection metadata; login is
native `auth login --standalone`. Headless login requires an existing integration.
Startup transfers credentials with standalone export/import through memory,
never a credential file or diagnostic. Auth probes own their process groups and
bound inherited pipes. Each execution gets separate data/cache/transient-state
paths and a disk database under `executions/agent-*`. Persistent configuration
still applies. Updates, sharing and automations are disabled. Overrides for
`OPENCODE_CONFIG_DIR`, `OPENCODE_CONFIG`, `OPENCODE_CONFIG_CONTENT`,
`OPENCODE_TEST_HOME` and `OPENCODE_DB` conflict with SDK ownership. This isolation
is not an OS sandbox; keyrings can remain OS-user shared.

To borrow an explicitly configured server:

```go
runtime := &agents.SDKRuntime{OpenCodeServer: agents.OpenCodeServer{
    Endpoint: "http://127.0.0.1:4500", Password: serverPassword,
}}
```

Borrowed startup needs no local executable/runtime directory and performs no
credential import or server reconfiguration. The caller owns process, model
credentials, database, project directory and native configuration. Remote URLs
require HTTPS; plaintext URLs require a literal loopback address. Endpoints may
include a reverse-proxy path prefix, but no URL credentials, query or fragment.
The SDK creates and later deletes only its fresh session (including its native
children) and uniquely named MCP registration. Closing one controller leaves the
server and other sessions running. The caller must provide exclusive control of
each SDK-created session; concurrent external prompts/interrupts on that same
session cannot be attributed by this version's session-only execution events.

## Instructions, tools, questions and content

Owned instructions are verbatim private ambient-instruction files, removed on
failure/close. Borrowed instructions use session instruction entries with a JSON
string value. Project and managed instructions continue to apply.

Go tools use authenticated HTTP MCP with local JSON Schema validation, redacted
errors and shared lifecycle events. Each controller registers a unique native MCP
name at its project location. Native MCP catalogs are **location scoped**, so
other sessions at that location may see those tool definitions. A caller-managed
server is trusted. Its pinned MCP client supplies non-model
`_meta["ai.opencode/sessionID"]`; the SDK verifies borrowed calls against its
owned session or a bounded native parent chain before running any handler.
Missing/foreign provenance is rejected. Native child observation and collaboration
origin authority remain unsupported; this ownership check does not advertise them.
Remote Go tools additionally require `OpenCodeServer.ForwardTools`, which returns
the authenticated endpoint URL as seen by the server and optional agent-lifetime
cleanup (for example a caller-managed reverse tunnel). Returned URLs require
HTTPS or literal loopback HTTP. Forwarding never receives model credentials.

`OnApproval` answers native `permission.asked` with `once` or `reject`; unhandled
requests are denied and permanent grants are never sent. Native rules/plugins
can still allow an operation without a callback. Callbacks run independently of
event intake and are canceled on native resolution or host-message completion.
User code must honor cancellation. A reply already in flight cannot be retracted.
Owned native descendants receive the same callbacks during an active host turn;
their answer text stays excluded. With no active host turn, owned permission asks
are rejected and session forms canceled without invoking host callbacks. Foreign
sessions never receive this controller's replies.
Interaction handling continues while native wait/accounting joins settlement.
Native wait does not flush the independent SSE feed. A known root successor
must reach its feed terminal before return; a changed busy period triggers a
fresh wait/cost snapshot while retaining the original prompt's terminal outcome.
The HTTP wait response has no SSE watermark: it cannot prove that an entirely
unseen successor start/text/terminal sequence has reached the subscriber. The
text cutoff includes the original prompt through its observed terminal and
successor periods already observed before return. A wholly unseen later period
is outside that text cutoff; its cost is included when already reflected in the
settled native snapshot. Its delayed text is excluded from the next host prompt
by the fresh inbox-delivery gate. This is not a universal feed-drain guarantee.
The startup barrier retains pending asks, and turn-end handoff denies/cancels
queued asks whose host interaction window has ended. Exact pinned native
already-resolved errors are accepted only for the matching interaction ID and
operation; unrelated missing-session or API failures remain errors.

Go MCP `request_input` and `request_questions` keep their shared validation.
Native session forms map string choices/free text and multiselect choices to
`OnQuestion`, including the pinned built-in `question` tool's optional,
custom-enabled fields (`packages/core/src/tool/plugin/question.ts:toField`).
The existing single-free-text `OnInput` fallback applies to option-free fields.
Native option values remain distinct from host IDs/display labels. The shared
response answers every field or cancels the entire form: per-field omission is
unavailable. A custom multiselect answer can select declared options or supply
one custom string through `Text`; mixed/custom lists are unavailable. `Text`
is never split into a list. Optional string fields preserve explicit empty
strings; required empty strings cancel, while a native multiselect containing
an empty string remains a valid selection. Unsupported conditional, constrained,
hidden, defaulted, numeric and external forms are canceled explicitly; invalid
answers and callback failures also cancel rather than sending a weakened answer.
Approval callback/event panics reject the permission without granting authority.
Global/location-only
elicitation is not attributed to a session and is ignored. Native forms have no
shared sensitive-field marker; configure callbacks for the content you accept.

The native event feed is server-wide. Sessions remain distinct, but unrelated
traffic also consumes each connection's finite event backlog. Overflow fails
the controller explicitly; it never reconnects or replays a prompt.

Native prompt text combines text blocks and text resources in order; images and
binary resources become supplied-content data URLs in `files[].uri`. Text must
precede attachments. Resource links and binary resources with identifying
`data:` URIs remain explicitly unsupported. Model acceptance remains independent
of this transport support. `StreamOutput` emits main-session text deltas and
authoritative text-ended snapshots, plus tool progress metadata. Reasoning,
child/other-session text, tool arguments and tool result bodies never become the
main answer. Native identities are replaced by task-scoped host IDs in events.

## Completion, interruption and accounting

`POST /api/session/{id}/prompt` returns a **queue receipt**, not completion. The
adapter correlates `session.inbox.delivered` with its fresh message ID, observes
a subsequent terminal event on its one live feed, and joins native settlement
with `/api/experimental/session/{id}/wait`. Matching delivery proves the prompt
was promoted within an execution, as in the pinned ACP translator. A native
steer may join an existing busy period whose `execution.started` predates this
host turn; a second start is unnecessary. A terminal event without the original
delivery cannot establish settlement.

Hard cancellation closes transport and makes the conversation unusable. Borrowed
connections also attempt bounded interruption of their owned session; a failed
request cannot prove that remote model work stopped.
`Interrupt` posts `/api/session/{id}/interrupt`; its `{interrupted}` response is
only acknowledgement. Reuse additionally requires original execution terminal,
native wait settlement and completed backend Run. Timeout, uncertain submission,
invalid receipt, failed execution, event disconnect/overflow or output-delivery
failure poisons the instance. The volatile SSE feed has no replay guarantee.
There is no reconnect, prompt retry or automatic work replay, even though native
message IDs offer idempotency. Explicitly start another agent to recover.

Parent-step token counters are deduplicated by assistant-message identity;
reasoning is added to output once. Native usage can incorporate context-sized
adjustments and does not prove complete billable coverage. `EstimatedUSD` and
`ChargedUSD` stay unknown; known parent valuations can appear in
`KnownEstimatedUSD`. Native USD can be provider-reported or catalog-priced.
Native session cost excludes descendants: the adapter composes a bounded,
paginated descendant tree at settlement, visiting each session once per snapshot,
with at most four independent child-list requests in flight. Private cumulative
baselines give task deltas. Missing/invalid/decreasing snapshots leave unknown
deltas; missing snapshots break the next baseline. Partial answers/cost snapshots
survive failure. Partial cost stays unknown when descendant coverage is
incomplete. Child cost is never added twice.
Preflight checks only for the first child; once child coverage is known, it does
not scan the retained tree again before prompt submission.

Native API access does not establish schema constraints or API/subscription
billing enforcement. This pinned prompt/session contract has no reviewed
conversation output-schema option: `OutputSchema` returns
`ErrUnsupportedOutputSchema`, and explicit API/Subscription billing returns
`ErrUnsupportedFeature`, before setup/model work. Native fork/resume and shared
native-child observation remain unsupported even though native routes exist.

## Evidence and validation

| Requirement | Deterministic native-path evidence |
| --- | --- |
| Startup, version, auth, fresh sessions, ownership and archives | `TestOpenCodeCostGapAndNegotiation`, `TestOpenCodeCallerManagedOwnership`, `TestOpenCodeEndpointValidationAndPrefix`, `TestOpenCodeSessionLogExportAndIsolation`, Linux auth-probe ownership regression |
| FIFO, global/provider concurrency, task identity and cleanup | `TestOpenCodeFIFOAndProviderConcurrency`, `TestOpenCodeLifecycleToolsAndAccounting`, `TestOpenCodeCheckpointAccounting` |
| Authenticated Go MCP, input validation, callbacks and borrowed session provenance | `TestOpenCodeToolAuthenticationInputAndApprovalDenial`, `TestOpenCodeBorrowedToolsAreSessionBound`, `TestOpenCodeNativeForms` |
| Main answer isolation and native content mapping | `TestOpenCodeLifecycleToolsAndAccounting`, `TestOpenCodeContentAdmissionAndSnapshots` |
| Queued/hard cancellation, shutdown, graceful settlement and explicit recovery | `TestOpenCodeInterruptionAndQueuedCancellation`, `TestOpenCodeHardCancellationAndUncertainInterruption`, `TestOpenCodeActiveCancellationAccountingAndExplicitRecovery` |
| Uncertain submission/disconnect, partial data and no replay | `TestOpenCodeNativeUncertaintyNeverReplays`, `TestOpenCodeFailurePreservesPartialAndPoisonsConversation` |
| Cumulative child-safe cost, pagination/gaps/decreases and unknown coverage | `TestOpenCodeNativeCostTree`, `TestOpenCodeNativeCostResetAndChildCoverage`, `TestOpenCodeCostGapAndNegotiation` |
| Unsupported schema/billing and independent capabilities | `TestOpenCodeRejectsUnsupportedBeforeSetup`, static reviewed capabilities plus pinned operation/schema evidence above |
| Native instructions event shape, provider authentication and child interactions | Instruction events in all native fixture runs; `TestOpenCodeFailurePreservesPartialAndPoisonsConversation`, `TestOpenCodeOwnedChildInteractions`, `TestOpenCodeIdleChildInteractionsDefaultDeny` |
| Failed-connection request exclusion, bounded coverage probes and final sockets | `TestOpenCodeRequestsRejectClosedConnection`, `TestOpenCodeChildCoverageDoesNotRescanKnownTree`, `TestOpenCodeBorrowedCleanupClosesFinalHTTPConnection`, `TestOpenCodeFixtureConcurrentTerminal` |
| Native successors, startup/end interaction handoff and native resolution races | `TestOpenCodeSettlementServicesSuccessorInteractions`, `TestOpenCodePreflightPreservesPendingInteractions`, `TestOpenCodeTurnEndDeniesQueuedInteraction`, `TestOpenCodeParallelIdleDenialsTolerateNativeResolution`, `TestOpenCodeInteractionResolutionErrorIdentity` |
| Publication synchronization, empty closed choices and concurrent child accounting | `TestOpenCodeOwnershipPublicationConcurrentLookup`, `TestOpenCodeNativeForms`, `TestOpenCodeCostTraversalOverlapsIndependentChildren`, `TestOpenCodeSettlementFailureKeepsChildCostUnknown` |
| Coalesced busy periods, approval panic containment and built-in question semantics | `TestOpenCodePromptJoinsExistingBusyPeriod`, `TestOpenCodeApprovalPanicRejectsWithoutLosingController`, `TestOpenCodeNativeForms`, `TestOpenCodeNativeQuestionDispatch` |
| Delayed successor feed after native wait, original outcome, fresh accounting and unobserved-period cutoff | `TestOpenCodeSettlementWaitsForDelayedSuccessorTerminal`, `TestOpenCodeSettlementServicesSuccessorInteractions`, `TestOpenCodeUnobservedSuccessorFeedCutoff` |

Fixtures use HTTP/SSE subprocesses and caller-managed test servers without model
requests. Race-instrumented subprocess tests use the CI setting
`GORACE=atexit_sleep_ms=0`:

```sh
GORACE=atexit_sleep_ms=0 go test -race -run '^TestOpenCode' -count=1 .
```

The separate live smoke test consumes quota and requires explicit opt-in against
a prepared pinned runtime. It was **not run for this migration**; deterministic
conformance does not certify credentials, entitlement or live model behavior:

```sh
UNIVERSAL_OPENCODE_LIVE=1 \
UNIVERSAL_OPENCODE_RUNTIME=/absolute/path/to/.runtime \
UNIVERSAL_OPENCODE_MODEL=provider/model \
go test -run '^TestOpenCodeLiveSmoke$' -count=1 .
```

Native archives use owned standalone session export or borrowed native HTTP
export through the same authenticated endpoint. Only session JSON is retained,
never the database or credential store. The shared manager coalesces exports,
preserves the previous archive on failure and attempts a final archive before
session/execution cleanup. An archive may contain unfinished work and does not
enable SDK resume/import. See [session logs](session-logs.md).
