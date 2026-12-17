# Codex binding

`AgentConfig.StreamOutput` enables `item/agentMessage/delta` and completed agent-message snapshots, preserving item identity behind host-generated message IDs. Item lifecycle metadata and MCP progress become `native.progress`; free-form MCP messages, inputs and outputs are excluded. The reviewed delta/progress schemas are checked in alongside the existing app-server schemas. Completed message snapshots replace streamed blocks, and the completed turn still selects the authoritative final answer.

The Go adapter controls unmodified **codex-cli 0.172.0**, using the app-server's bidirectional JSON-RPC WebSocket protocol. [Official app-server documentation](https://learn.chatgpt.com/docs/app-server) describes initialization, threads, turns, approvals and authentication. Reviewed generated schemas are under `contracts/codex/0.172.0/`; the manifest pins official Linux release artifacts.

Installation includes the matching official `codex-code-mode-host` companion next to `codex`. Both archives are pinned by checksum and promoted together; startup verifies both executables before accepting work. The companion has no version command, so its version is bound through the pinned release artifact and verified receipt.

The transport remains **experimental and unsupported upstream**. Changing the
connection does not make Codex stable. The binding stays at 0.172.0: its exact
binary supports `--listen ws://127.0.0.1:0`, capability-token authentication and
one JSON-RPC object per WebSocket text message. The SDK checks the server's
`initialize.userAgent` version before account or thread operations. Reviewed
transport evidence is in [the pinned contract](../contracts/codex/0.172.0/websocket-contract.json).

By default, each agent starts a private server with an OS-selected loopback
port, a fresh transport token and the runtime's private `CODEX_HOME`. The SDK
reads only the validated listener address from the startup banner, completes an
authenticated WebSocket upgrade within the startup deadline, then initializes
the protocol. Process stdout is discarded. The SDK closes its connection and
terminates its own process group on close, failed startup or hard cancellation.
No Codex path falls back to stdio.

To connect to a server you manage:

```go
runtime := &agents.SDKRuntime{
    CodexServer: agents.CodexServer{
        Endpoint: "ws://127.0.0.1:4500",
        BearerToken: os.Getenv("CODEX_SERVER_TOKEN"),
    },
}
```

Start that server separately with the pinned binary and a private state directory:

```sh
CODEX_HOME=/path/to/private/codex-state codex app-server \
  --listen ws://127.0.0.1:4500 \
  --ws-auth capability-token --ws-token-file /path/to/private/transport-token
```

The token authenticates the network connection; it is separate from native model
credentials. For a borrowed server, `SDKRuntime.Directory`, local installation
and local model credentials are unnecessary. Authenticate it separately and
select matching `AgentConfig.Billing`: the SDK reads the existing account
without requesting credential refresh, uploading API keys, logging in or out.
`Login` only checks a borrowed server's existing subscription account. The caller
owns server upgrades, state, authentication renewal and shutdown. Closing an
agent closes that agent's connection; it never sends a server shutdown, archives
other threads or kills the borrowed process. A disconnect can leave server-side
work running: inspect it and settle it through the caller's own controls before
starting replacement work.

Plain `ws` is accepted only for literal loopback IP addresses. Other hosts require
`wss` and an explicit bearer token, with certificate verification through the
system trust store. Terminate TLS in a trusted proxy; the pinned server itself
listens on `ws`. URLs cannot carry user info, query credentials or fragments.
Do not expose an unauthenticated listener. Neither endpoint URLs, tokens nor
provider diagnostics are included in SDK connection errors. Proxy environment
variables are not used for this connection.

For remote servers, native paths (working directory, skills, private state and
file/image inputs) belong to the server filesystem. Arrange shared paths where
needed. Go tools still use an authenticated loopback HTTP MCP endpoint on the Go
host: the native server must be able to reach that endpoint, for example in the
same host network namespace or through caller-managed forwarding. Set
`CodexServer.ForwardTools` to create that forwarding before thread initialization.
The hook receives the local MCP URL and returns its URL as seen by the native
server, an optional cleanup function, and an error. The SDK retains MCP bearer
authentication and closes forwarding on failed startup or agent close. Forwarded
URLs require HTTPS or literal loopback HTTP (for reverse tunnels). The caller
owns the trusted proxy/tunnel; hook errors are redacted. A WebSocket proxy alone
does not forward tool HTTP traffic or local files.

A connection failure or uncertain submission fails the conversation explicitly.
There is no reconnect or prompt replay, including overloaded RPCs. Only the
initial dial to a newly started SDK-owned listener can retry before protocol
initialization. Received partial text and accounting retain their existing
semantics. Graceful interruption still requires the exact turn's terminal
settlement before reuse; merely closing a borrowed connection proves no server-side
settlement. Queuing, concurrency, child observation and scoped streaming continue
through the existing per-agent router.

The deterministic provider fixtures run over real WebSockets. The opt-in
`TestOfficialNativeInitializers/codex` checks startup and new-thread creation
without model work. `TestLiveSmokeCodex` remains explicitly gated by
`UNIVERSAL_LIVE_CODEX=1` and `UNIVERSAL_LIVE_DIR`; it now exercises the owned
WebSocket path, Go MCP calls, follow-up identity and accounting. Set
`UNIVERSAL_LIVE_CODEX_ENDPOINT` and `UNIVERSAL_LIVE_CODEX_TOKEN` to exercise a
caller-managed subscription server instead (the local runtime directory is then
optional).

Each Go agent owns one app-server connection and one new thread. `Instructions` maps to `developerInstructions`, preserving native system instructions and tools. Go tools use a private authenticated HTTP MCP server configured on the thread. Explicitly registered Go tools are authorized on this private MCP server and restricted to its registered catalog, matching Claude’s allowed-tools behavior. Native shell/file authorization still uses the configured approval policy and `OnApproval`. Native skills/plugins, subagents and compaction remain native. Follow-ups reuse the same thread. Hard cancellation, thread loss and uncertain interruption fail subsequent messages until the workflow explicitly starts another agent. Explicit [graceful interruption](interruption.md) uses the pinned `turn/interrupt` request and exact `turn/completed` evidence; only confirmed settlement plus the original Run return permits reuse.

Collaboration-operation calls through this native HTTP endpoint are unsupported. Calls reaching a prepared handler return `ErrCollaborationOrigin` (matching `ErrUnsupportedFeature`); malformed inputs can fail earlier during schema validation. Ordinary Go tools retain their existing behavior. The adapter does not establish exact originating SDK work for an HTTP call. The pinned producer sets [`_meta.callId`](https://github.com/openai/codex/blob/3d86e43b075adeba2193ec5c22ac92f55afd82e6/codex-rs/core/src/mcp_tool_call.rs#L1526) from the canonical MCP invocation, while optional [`itemId` and `windowId`](https://github.com/openai/codex/blob/3d86e43b075adeba2193ec5c22ac92f55afd82e6/codex-rs/core/src/tools/context.rs#L133) describe the originating model call or code-mode cell across waits. Thread/session identity and a limited event match are not a complete original-work proof for all supported native configurations. No current-parent context is promoted to collaboration authority for an unverified HTTP origin.

Supported `Native` options:

| Object | Fields |
|---|---|
| `thread` | `approvalPolicy`, `approvalsReviewer`, `sandbox`, `serviceTier`, `config` |
| `turn` | `effort`, `summary`, `outputSchema` |

For example: `Native: map[string]any{"thread": map[string]any{"sandbox": "read-only", "approvalPolicy": "untrusted"}}`. Values must satisfy the pinned native schema. Thread/turn IDs, input, model, directory, instructions, credentials and MCP configuration belong to the controller and cannot be overridden. Old `client`, `codexPathOverride`, `sandboxMode`, `skipGitRepoCheck`, dynamic-tool, resume, and SDK execution options are rejected with migration guidance. Put filesystem skills and supported native settings in the private `CODEX_HOME` or project configuration.

`thread.config` accepts boolean switches for `features.shell_tool`, `features.unified_exec`, `features.js_repl`, `features.code_mode`, `features.multi_agent` and `features.multi_agent_v2`. A deterministic host can disable these model-facing tools while retaining its registered Go MCP tools. These switches come from the pinned native configuration schema; arbitrary configuration and MCP overrides are rejected. Omitted switches retain the provider defaults.

Shared `AgentConfig.OutputSchema` maps to `turn/start.outputSchema`, documented by the pinned generated schema. The final answer is parsed and validated locally before it appears in `Result.Structured`; ordinary `Result.Text` is retained. A local schema mismatch fails that task with its usage intact and leaves the completed thread available for a follow-up. Shared `OutputSchema` conflicts with the legacy `Native.turn.outputSchema` field; use one or the other. The legacy native-only option continues to return text without the shared validation contract.

Command/file-change authorization maps to `OnApproval`; allow-once returns native `accept`, denial returns `decline`. Additional permission requests receive only turn-scoped grants. Native policy may allow operations without a callback. `item/tool/requestUserInput` maps to `OnQuestion` with every question, native question ID, header, option label/description, free-text availability and sensitivity flag. Native options have no IDs, so the SDK generates request-scoped option IDs. The pinned TUI selects one option. When `isOther` is true and options exist, the SDK adds its synthetic **None of the above** option with a generated ID; it does not enable arbitrary free text in place of a selection. Codex choices expose `AllowNotes`, so a `Notes` pointer may accompany any selected option, including the synthetic option. The SDK sends the selected label followed by `user_note: <trimmed note>` when the note is nonempty, matching the [pinned TUI](https://github.com/openai/codex/blob/3d86e43b075adeba2193ec5c22ac92f55afd82e6/codex-rs/tui/src/bottom_pane/request_user_input/mod.rs#L862). Notes without a selection and skipped choice questions are unsupported and fail validation. Duplicate labels, including collisions with the synthetic label, are rejected.

A question with no options accepts `Text` and can fall back to `OnInput` when it is the only nonsensitive question. The SDK serializes that text as a trimmed `user_note` entry too; blank text becomes an empty native answer list. `isOther` has no effect without options. Shared MCP and Claude retain their own free-text semantics and currently reject selection notes.

`isSecret` requires explicit `AllowSensitiveQuestions` plus `OnQuestion`. The SDK validates thread/turn identity and answer membership before sending the native `answers` map. Receiving `serverRequest/resolved` cancels the pending callback with that exact typed request ID and rechecks that context after writer acquisition, immediately before calling the OS write. A reply canceled at that check is skipped. Later cancellation can race with the write and cannot retract it once started. Other callbacks and the turn can remain active. This is handling for the received native signal, not a claim that an independent withdrawal is guaranteed during an active single-client turn. Cancellation is an RPC error because this native response has no cancellation field. Deprecated `autoResolutionMs` never supplies an answer or approval. Unsupported question fields fail explicitly; MCP elicitations remain declined. Shared MCP `request_questions` also supports multi-select.

`thread/tokenUsage/updated.tokenUsage.total` provides the cumulative baseline. Per-message token deltas include every reported model call; `last` is not used. Cached input is disjoint from uncached input, and output already includes reasoning. Unreported model routing or tool costs remain outside the estimate.

For SDK-owned servers, private `CODEX_HOME` retains native credentials; app-server itself performs refresh. Login checks `account/read` with native refresh enabled before work, and `LoginHeadless` delegates `codex login --device-auth`. Explicit API billing uses environment-provided `CODEX_API_KEY`/`OPENAI_API_KEY` through native account login in separate API state. Subscription/API conflicts fail. The app-server has no auto-upgrade operation in this execution path; binaries remain pinned. See [official authentication guidance](https://learn.chatgpt.com/docs/auth).

Subscription support is for users running their own workflow binaries with their own accounts. App-server authentication is not permitted for commercial or hosted services; those need the applicable supported authentication arrangement. Consult [the current auth endpoint conditions](https://learn.chatgpt.com/docs/app-server#auth-endpoints).

See [native child observation](native-children.md) for cross-turn lifecycle support, unknown attribution, accounting ownership, and native concurrency/spending limits.

See [native history forks](forks.md) for the optional native fork capability, exact source/authorization checks, fresh child ownership and inherited-accounting limits.
