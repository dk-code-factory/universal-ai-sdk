# Antigravity binding

`AgentConfig.StreamOutput` exposes text `agent_message_chunk` updates as deltas for one synthetic message per task, followed by a full snapshot on successful prompt completion. For the reviewed 1.5.28 binding, this adapter consumes text chunks without native message identity. It does not consume optional `messageId` values or infer boundaries between native assistant messages. `tool_call` and `tool_call_update` expose only normalized kind/status and a host-generated operation ID; native titles, locations, raw inputs and outputs are excluded. Updates that omit kind or status retain the last known value for that operation. The final `session/prompt` result remains authoritative for task completion.

The Go adapter connects over the repository-owned **universal-antigravity-acp-v1** WebSocket service, which controls unmodified **Antigravity CLI 1.5.28** (`agy acp --stdio`) using ACP 1. Default execution uses an SDK-owned loopback service; set `SDKRuntime.AntigravityServer` for an independently managed service. See [network execution, deployment and ownership](antigravity-server.md). Checked-in initialization capabilities and CLI help live under `contracts/antigravity/1.5.28/`. Native tools, subagents, compaction and skill/plugin discovery remain native.

`Instructions` uses `_meta.antigravity.systemPrompt.append` when the initializer advertises that extension. Missing prompt-append or HTTP MCP capability rejects startup. Registered Go tools use ACP HTTP MCP server descriptors with an authenticated agent-specific endpoint. One service-owned process and one new ACP session belong to each Go agent. Protocol loss or uncertain cancellation fails that instance, without reconnecting or replaying work.

The supported `Native` field is `agent`, a nonempty native agent selector. Old Python `config`, `python`, `saveDir`, trajectories, resume, permission bypasses and replacement system prompts are rejected. Use native files/plugins for supported customization and `SDKRuntime.Env` for credentials. Model selection must match `session/new.models.availableModels`; partner catalogs available in other Antigravity products cannot be assumed available to a generic ACP client. See [ACP model availability](https://antigravity.google/docs/ide/extensions/acp/#models-and-thinking-level).

The pinned ACP contract advertises no output-schema constraint. `AgentConfig.OutputSchema` with `SDKRuntime` is rejected before model work with `ErrUnsupportedOutputSchema`; the SDK does not replace schema enforcement with prompt instructions. Custom backends remain responsible for their own native constraints and may supply `Response.Structured` for shared local validation.

Collaboration-operation calls through the native HTTP MCP endpoint are unsupported. Calls reaching a prepared handler return `ErrCollaborationOrigin` (matching `ErrUnsupportedFeature`); malformed inputs can fail earlier during schema validation. This adapter does not verify the call's exact originating SDK work. It never substitutes the current parent turn for unknown native origin. Ordinary Go tools retain their existing behavior; native MCP capability alone does not establish collaboration-operation authority.

`session/request_permission` maps to `OnApproval`. Allowing selects only an `allow_once` option; denying selects `reject_once`, or cancellation when no matching option exists. Permanent grants are never selected. Unsupported ACP client filesystem/terminal requests fail explicitly rather than running untracked host actions. Questions use the shared MCP `request_input` tool (`OnInput`) or `request_questions` (`OnQuestion`). The latter preserves supplied question/option IDs, multi-select, free-text and sensitivity declarations, with answer validation and cancellation. Arbitrary ACP dialogs have no native typed mapping.

ACP usage updates distinguish context occupancy (`used`/`size`) from billable tokens. The adapter does not value occupancy. API-equivalent token cost remains unknown without reported billable counters. Cumulative USD `cost` values can yield per-message deltas; other currencies and missing values remain unknown.

The adapter passes its private `ANTIGRAVITY_APP_DATA_DIR` as ACP `--gemini-dir` to isolate native files, including conversation history. It leaves `--app-data-dir` at its default: in 1.5.28 that flag selects a relative language-server data namespace, and an absolute path prevents session creation. `AGY_CLI_DISABLE_AUTO_UPDATE=1` suppresses the pinned CLI's self-updater. Subscription Login delegates native Google sign-in; headless mode uses `login --no-browser`. Cached auth is checked by `login --status` before startup. Explicit API credentials instead use ACP `authenticate` with the provider's advertised method; native OAuth status is not an API-key validity check.

Linux subscription authentication needs a running D-Bus session and an accessible, unlocked Secret Service keyring such as GNOME Keyring or KWallet. Setup probes the service without reading secrets. A directory does not isolate OS-user keyring storage. See [native Linux troubleshooting](https://antigravity.google/docs/cli/troubleshooting/).

## Live CI

The release workflow runs `TestLiveAntigravity` in its `Antigravity live` integration job after the verification stage and before publication. This job runs only for version-tag releases; ordinary push, pull-request, and manual CI runs do not execute it or receive its credential. It installs the checksum-pinned CLI, restores the native login into a temporary Linux keyring, and verifies actual model replies, a Go tool call, conversation recall, an approved native file operation, accounting and cleanup. Missing or invalid authentication blocks publication; the test must execute and pass rather than skip.

To provision or renew the secret after native browser sign-in, run this command from a Linux D-Bus session with the keyring unlocked and `gh` authenticated for the repository:

```sh
/usr/bin/python3 scripts/antigravity-ci-auth.py save --repo OWNER/REPO
```

This explicit CI provisioning utility requires `python3-dbus`. It reads only the native `service=gemini, username=antigravity` credential, requires a refresh token, and sends it directly to `gh secret set ANTIGRAVITY_KEYRING_B64` through stdin. The value is never printed or written to a local file. GitHub encrypts the Actions secret; base64 only preserves the native bytes during transport. CI restores it only for the live step and removes the environment variable before starting the native application. Refresh happens through the native CLI; if the saved refresh token is revoked, repeat sign-in and provisioning.

Subscription access targets users running their own binaries and accounts. Hosted/commercial use and account credential intermediation require separate review of [Antigravity's current conditions](https://antigravity.google/docs/faq/).

See [native child observation](native-children.md) for cross-turn lifecycle support, unknown attribution, accounting ownership, and native concurrency/spending limits.
