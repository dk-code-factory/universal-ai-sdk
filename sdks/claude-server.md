# Claude Code network execution

The Claude provider uses **universal-claude-stream-v1**, this repository's HTTP/WebSocket wrapper around the unmodified Claude Code **2.1.337** SDK `stream-json` interface. The normal path starts a private loopback HTTP service in the SDK process. The Go adapter connects over WebSocket; the service owns the native child process. A caller-managed service can run independently with the packaged command or `NewClaudeService` handler.

This is a CLI SDK protocol bridge implemented in Go. It does not depend on the JavaScript Agent SDK at runtime and is not a native `claude serve` command. It preserves the provider's existing native agent loop, built-in tools, skills, plugin discovery, compaction, subagents and native state.

## Interface evidence and pinning

The official 2.1.337 binary's verified checksum and help establish its SDK input/output, partial-message, schema and fork flags. The matching [Agent SDK 0.3.337 release](https://github.com/anthropics/claude-agent-sdk-typescript/releases/tag/v0.3.337) states CLI parity. Its [published package declarations](https://registry.npmjs.org/@anthropic-ai/claude-agent-sdk/-/claude-agent-sdk-0.3.337.tgz) define a `Transport` abstraction for process and WebSocket communication, and `spawnClaudeCodeProcess` for remote or container execution of the CLI.

The package also exposes a browser `query()` network client for WebSocket or CCR SSE and a worker bridge that uses server-issued ingress credentials and worker epochs. These are network client/worker interfaces; they do not package a self-hosted server or establish a local CLI listener contract. The main `query()` options do not specify a general self-hosted endpoint. No suitable native server command was verified in the pinned binary. The [official hosting example](https://platform.claude.com/cookbook/claude-agent-sdk-07-hosting-the-agent) places an application HTTP service around the Agent SDK. The CLI's enterprise gateway and Claude apps Remote Control are separate products/interfaces; they do not establish the Go tool and callback contract required here. The selected implementation therefore wraps the already reviewed SDK stream rather than adopting an undocumented internal network protocol. Evidence, package digest and verification limits are retained in [network-contract.json](../contracts/claude/2.1.337/network-contract.json).

The service runtime verifies the exact pinned artifact receipt and native version. Clients require the bridge subprotocol and a readiness envelope naming protocol v1 and 2.1.337. Update this repository's bridge and contract together; arbitrary CLI versions are unsupported.

## Deployment and ownership

With `SDKRuntime.ClaudeServer.Endpoint` empty, startup verifies the local private runtime and authentication, binds an ephemeral literal loopback port, generates a private bearer token and connects once. Each logical agent owns one service, native process and fresh conversation. Close releases that service and process, including native descendants, while retaining the private native credential/state directory.

For an independent service, build the same repository revision used by the client:

```sh
go build -o bin/claude-server ./cmd/claude-server
# Provision UNIVERSAL_CLAUDE_BRIDGE_TOKEN through your secret manager (32+ bytes).
# Prepare/install/login the pinned runtime separately, using the existing APIs.
bin/claude-server --runtime /private/native-runtime --listen 127.0.0.1:8080 --max-conversations 32
```

The command does not install providers or initiate login. Native credentials and `SDKRuntime.Env` belong to the server host. They are never copied from a borrowed client runtime. `CLAUDE_CONFIG_DIR` remains under that server's private runtime; native updates remain disabled. Model authentication and billing checks execute on the service before native process readiness. The bridge bearer is a separate network capability granting code execution with the service's OS authority. Restrict it to trusted callers and protect the service, its working directories, native state and TLS terminator accordingly.

```go
runtime := &agents.SDKRuntime{
    ClaudeServer: agents.ClaudeServer{
        Endpoint: "ws://127.0.0.1:8080/v1/conversations",
        BearerToken: bridgeToken,
    },
}
```

Borrowed clients need no local installed Claude binary or runtime directory. The provider config's `Directory` and plugin paths name locations on the **server**. Embedded input content crosses the connection; ordinary filesystem tools execute on the server. The caller provisions the server filesystem and owns any remote workspace exclusion. A local SDK workspace lease is inherited by owned native processes; an OS file descriptor cannot be transferred to an independent host. Native history export for Claude remains unsupported, as before; the SDK session log manager continues recording shared records.

Remote endpoints require `wss`, authenticated TLS and a token. Cleartext `ws` accepts only literal loopback IP addresses, never DNS names such as `localhost`. No proxy environment variables or credential-bearing redirects are used. Host the private HTTP listener behind a trusted TLS reverse proxy with WebSocket upgrades and suitable long-lived connection timeouts. Every route, including readiness and deletion, requires the bearer. `ClaudeService.Close(ctx)` seals admission and joins its native processes; `http.Server.Shutdown` alone does not close upgraded WebSockets. The command handles termination signals with both operations. The caller owns borrowed service shutdown; closing an SDK agent deletes only its own conversation/process.

Go MCP tools remain in the client process and use their existing distinct bearer authentication. For a service on another host, configure `ClaudeServer.ForwardTools` to expose the SDK's local MCP URL through a caller-managed tunnel or HTTPS endpoint. The hook receives the URL, never native model credentials; the SDK transmits the tool bearer only to the authenticated service. Its returned URL must use HTTPS or literal loopback HTTP. Arrange that the returned address is reachable from the service and clean up the forwarding resource through the returned function. Tools on remote endpoints require this hook. Permission and typed-question callbacks travel over the conversation WebSocket and execute in the Go client. Privileged collaboration provenance retains the [existing Claude limitation](claude.md).

## Protocol v1

| Operation | Contract |
|---|---|
| `GET /v1/ready` | Authenticated service admission readiness; JSON `protocol` and `version`. This does not log in or execute a model. Native authentication/readiness is checked separately when opening a conversation. Closed services return 503. |
| `GET /v1/conversations` | Authenticated WebSocket upgrade using subprotocol `universal-claude-stream-v1`. Capacity exhaustion returns 503; no queued or reconnecting admission. |
| First client text frame | `{protocol, config, billing, toolsURL?, toolsToken?, source?, conversation?}`. `config` is the serializable Claude AgentConfig; Go handlers and tool definitions stay local. Normal starts omit source/conversation. The SDK's explicit fork operation alone supplies an owned source and a fresh fork ID. |
| First server text frame | `{protocol, version, id}` only after the pinned native process starts. `id` is a private, connection-scoped bridge handle. Startup failures instead carry a safe `error` category, without native diagnostics or a process handle. Native initialize still must succeed before the SDK publishes the agent. |
| Remaining frames | One native SDK JSON value per WebSocket text frame, in original order. The server compacts input JSON into one native line. It forwards native results, usage, callbacks, cancellations and child observations without replacing the native control logic. Binary, malformed and oversized frames terminate the conversation. |
| `DELETE /v1/conversations/{id}` | Authenticated, idempotent close. Closes the socket, stdin and native process group, waits for physical cleanup, then returns 204. Missing handles have already finished. The client never treats a failed close request as successful settlement. |

No endpoint lists or attaches to another live conversation. A new socket always launches a new native process. Explicit forks create fresh processes and identities with native history; a borrowed service checks its active source ownership. Ordinary reconnect/resume is unsupported. The finite service capacity includes startup reservations; native execution remains sequential per connection. The SDK's existing per-agent FIFO and shared provider concurrency gates remain the queue owners. Different accepted connections can execute concurrently within the configured service capacity.

Native stdout frames and callback/event backlogs are bounded by the existing runtime limits (default event frame size 16 MiB, event backlog 256, callback limit 128). That event bound applies only to native output. Authenticated client input retains the existing native stdin size behavior: the shared content API admits at most 8 MiB before serialization, and JSON escaping can expand its wire representation. Legacy string prompts retain their existing input behavior. A service owner can explicitly impose a separate positive `ClaudeService.MaxInputBytes` / `--max-input-bytes` policy for each client message, including startup; the default zero adds no input cap. A configured cap can reject otherwise valid shared content and loses that conversation. The readiness envelope has a separate 64 KiB client bound. Native stderr is discarded, and protocol bodies and credentials are excluded from transport diagnostics. A separate FIFO input writer has a 256-frame backlog; overflow terminates the conversation rather than blocking socket observation or dropping messages. Slow output writes have a 30 second deadline. The service does not retain a replay journal or event cursor.

The unchanged Go parser selects main-answer streaming by native session and parent identity, retains native `structured_output` for local schema validation, and computes per-task deltas from native cumulative `modelUsage` and cost, including subagent/internal query usage when reported. Missing, reset or incomplete accounting remains unknown. Native error results preserve available genuine text/accounting. Typed-question representation and permission behavior retain the pinned adapter's documented limits.

Startup cancellation also bounds TCP/TLS upgrade, bridge readiness and native initialization, preserving the caller’s cancellation error. Cancellation closes the WebSocket before waiting on deletion of the owned native process. The service keeps socket reads separate from native stdin writes, so disconnect initiates process termination even while native stdin is blocked. It joins both forwarding directions before releasing admission, independently of a healthy DELETE response. Shutdown acknowledgements use the caller’s cancellation/deadline; expiry returns an explicit error and lost partial recovery view while the already requested cleanup drains. An unacknowledged close never becomes successful settlement. Transport loss, invalid frames and uncertainty explicitly poison the logical conversation. Reconnects never replay prompts, callbacks or initialization and never synthesize a successful result. Claude graceful-interrupt/steering capability reporting remains unchanged: this bridge does not turn destructive cancellation into a verified graceful control capability. Native child settlement and cost uncertainty retain the shared provider rules.

## Validation

Ordinary tests use deterministic offline native fixture subprocesses through real network listeners. The existing Claude conformance, streaming, content, questions, native child, fork, accounting, cancellation and shared-provider tests now exercise the owned network path. Bridge-specific tests also exercise a separate borrowed service, independent connections, Go MCP/tools/input, permission/question callbacks, schema validation, authentication, admission, shutdown and uncertain-conversation rejection. Fixtures establish transport behavior; they do not certify live credentials, model behavior or production deployment.

Live validation is separately opt-in, uses only a prepared pinned runtime and never performs installation or login:

```sh
UNIVERSAL_LIVE_CLAUDE=1 UNIVERSAL_LIVE_DIR=/private/native-runtime \
  go test -run '^TestLiveSmokeClaude$' -count=1 .
```

For an independently running service, additionally set `UNIVERSAL_LIVE_CLAUDE_ENDPOINT`, `UNIVERSAL_LIVE_CLAUDE_TOKEN` and, when needed, `UNIVERSAL_LIVE_CLAUDE_WORKDIR` to a directory visible on that host. The smoke test uses Go MCP tools, so the endpoint must share loopback reachability with the client. Remote tool forwarding requires an embedding-specific hook rather than an environment-only smoke configuration. Live tests were not run as part of this migration.
