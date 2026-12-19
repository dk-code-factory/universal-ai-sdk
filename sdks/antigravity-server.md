# Antigravity network execution

Antigravity uses **universal-antigravity-acp-v1**, this repository's HTTP/WebSocket service around unmodified **Antigravity CLI 1.5.28**, ACP protocol 1. The default path starts an authenticated loopback service in the SDK process. The Go client connects over WebSocket; the service owns `agy acp --stdio --gemini-dir <private-state>`. An independent service is packaged as `cmd/antigravity-server` and `NewAntigravityService`.

This is an explicit Go wrapper, with no Python SDK dependency. It retains the CLI's native tools, permissions, project configuration, skills, plugins, compaction and agent loop. It is not a native Google HTTP endpoint, direct Gemini client or managed Remote Agent replacement.

## Interface evidence and version boundary

[Google's ACP documentation](https://antigravity.google/docs/cli/acp/) defines JSON-RPC over stdin/stdout. The checksum-pinned official 1.5.28 archive was independently extracted and its version and CLI/ACP help inspected offline. ACP exposes stdio, private storage and native agent options; its help specifies no network listener. The hidden `server` subcommand requires `AGY_ENABLE_SHARED_SERVER=1`; its management help exposes no external control API/schema or listener flags. No supported external control contract for it was verified. The [current changelog](https://antigravity.google/docs/changelog/?tab=cli&version=1.6.0) introduces the public shared CLI server and Web UI hub in 1.6.0, outside this binding's pin.

The [Python SDK overview](https://antigravity.google/docs/sdk/overview/) describes a separate bundled `localharness` with local WebSocket JSON/protobuf transport. It does not establish the pinned CLI ACP interface. Managed Remote Agents and Remote Control likewise do not establish this local harness contract. This implementation packages the documented ACP interface instead. Sources, checksum, inspected boundaries and limits are in [network-contract.json](../contracts/antigravity/1.5.28/network-contract.json), alongside the pinned help snapshots.

Build the service and client from the same repository revision. The service verifies the existing exact native artifact receipt and version before process startup. WebSocket readiness names the wrapper protocol and native version; the client independently requires ACP `initialize.protocolVersion=1` and `agentInfo.version=1.5.28`. Unversioned docs do not add capabilities to the pin.

## Deployment and ownership

With `SDKRuntime.AntigravityServer.Endpoint` empty, startup verifies the private local runtime and billing/authentication, binds an ephemeral literal loopback address, generates a private bearer and connects once. Each logical agent owns one service, process and fresh ACP session. Close terminates that process group and service; persistent native authentication/state remains private to the runtime. Owned processes inherit any SDK workspace lease.

For a separately managed service:

```sh
go build -o bin/antigravity-server ./cmd/antigravity-server
# Provision UNIVERSAL_ANTIGRAVITY_BRIDGE_TOKEN through your secret manager (32+ bytes).
# Prepare/install/login the pinned runtime separately using the existing APIs.
bin/antigravity-server --runtime /private/native-runtime --listen 127.0.0.1:8080 --max-conversations 32
```

The command does not install or log in. The service host owns native credentials and environment, private `ANTIGRAVITY_APP_DATA_DIR`/`--gemini-dir` state, filesystem and native customization discovery. Native automatic updates remain disabled. Linux subscription access still requires a D-Bus session and an unlocked Secret Service keyring; directory isolation does not isolate an OS-user keyring. API access uses server-side credentials and the natively advertised ACP authentication method. Readiness conveys only the selected method ID, never model credentials. Borrowed client `Env` is never sent or used to override server authentication.

```go
runtime := &agents.SDKRuntime{
    AntigravityServer: agents.AntigravityServer{
        Endpoint: "ws://127.0.0.1:8080/v1/conversations",
        BearerToken: bridgeToken,
    },
}
```

Borrowed clients require no local runtime directory or installed CLI. `AgentConfig.Directory` names a directory on the service host; relative paths resolve there and the bridge returns the resolved native workspace. Embedded content crosses the network; ordinary native file/terminal tools run on that host. The caller provisions its filesystem, native project/skill files and remote workspace exclusion. OS workspace lease descriptors cannot cross to an independent service. Closing one SDK agent affects only its own connection/process, leaving the borrowed service and other agents alive. Native archive/fork/shared-resume limitations remain unchanged; shared SDK session records continue to work.

The endpoint bearer grants native execution with the service's OS authority. Restrict it to trusted callers. Remote endpoints require `wss` with authenticated TLS; cleartext `ws` accepts only literal loopback IPs. The client bypasses proxy environment settings and does not follow credential-bearing HTTP redirects. Terminate TLS at a trusted reverse proxy configured for WebSocket upgrades and long-lived connections. Every route requires authentication, including readiness and deletion. Call `AntigravityService.Close(ctx)` to seal admission and join processes before stopping the host; `http.Server.Shutdown` alone does not close upgraded connections. The packaged command handles both operations on termination.

Go tools stay in the client and retain their distinct authenticated MCP endpoint. For another service host, `AntigravityServer.ForwardTools` must expose that endpoint through a caller-managed tunnel or HTTPS forwarding address reachable from the service. The hook receives the local URL and returns the service-visible URL plus an agent-owned cleanup function. Only HTTPS or literal-loopback HTTP tool URLs are accepted. Native permission requests travel over ACP on the WebSocket and execute `OnApproval` in Go. `OnInput` and `OnQuestion` use the existing authenticated MCP tools. Collaboration-operation provenance retains the [existing restriction](antigravity.md).

## Protocol v1

| Operation | Contract |
|---|---|
| `GET /v1/ready` | Authenticated admission readiness with JSON `protocol` and `version`; 503 after closure. It does not validate native credentials or execute model work. |
| `GET /v1/conversations` | Authenticated WebSocket upgrade with subprotocol `universal-antigravity-acp-v1`. Admission, including startup, has a finite positive conversation cap; exhaustion returns 503. |
| First client text frame | `{protocol, config, billing}`. Serializable Antigravity AgentConfig; Go handlers/tool definitions stay local. No client native environment or credentials. |
| First server text frame | `{protocol, version, id, directory, authMethod?}` after a verified process starts. The private handle identifies only this connection. `directory` is the resolved server workspace; `authMethod` selects server API authentication. Startup failures carry a safe `error` category instead. ACP initialization/authentication/session creation must still succeed before SDK publication. |
| Remaining frames | One native ACP JSON value per WebSocket text message, preserving JSON-RPC markers, identifiers, order and callbacks. Input is compacted into one native line. Binary/malformed/oversized frames fail the conversation. |
| `DELETE /v1/conversations/{id}` | Authenticated idempotent physical cleanup acknowledgement: close socket, terminate/join native process group and forwarding directions, then 204. Missing handles have already finished. Failed acknowledgement never establishes settlement. |

Each new socket launches a fresh native process and `session/new`. There is no attach/list/reconnect/replay endpoint. Native tools and callbacks remain in ACP; the service does not implement a replacement agent loop. Per-agent FIFO and global/provider concurrency remain in the SDK. Different admitted connections may run concurrently.

Native output uses `SDKRuntime.MaxEventBytes` (default 16 MiB). Existing event/callback backlogs remain 256/128. Input has an independent policy: the shared content API admits up to 8 MiB before encoding, and JSON escaping may expand it beyond 16 MiB. Legacy string prompts retain their prior input support. A host can impose a separate positive `AntigravityService.MaxInputBytes` / `--max-input-bytes` cap per client message, including startup; default zero adds no cap. A smaller host cap can reject otherwise valid content. The ordered native input writer queues at most 256 frames plus its active write; overflow fails the conversation. This count bound does not bound total retained input bytes. Output writes have a 30 second deadline. Readiness has a separate 64 KiB client bound. Stderr is discarded; transport errors exclude native diagnostics and bodies.

The existing Go ACP parser still gates prompt images/resources, HTTP MCP, appended instructions and model selection on native advertisements. It scopes text/progress updates to the owned session, preserves approval/question behavior and records actual partial output/accounting on failure. Context occupancy is never billable tokens; reported cumulative USD can yield per-task deltas, while missing billable counters remain unknown. Output schemas and graceful interruption remain unsupported. Transport does not establish additional capabilities or child settlement.

Cancellation covers TCP/TLS upgrade, readiness, native verification and initialization. The service observes socket closure while native startup is pending and while stdin is blocked. It terminates the native group and joins the output reader and ordered input writer before releasing admission, even when DELETE is unavailable. The client closes its socket before waiting for cleanup acknowledgement. Caller cancellation/deadline bounds that wait; uncertainty produces an explicit error and lost partial recovery view while cleanup drains. Disconnect never triggers automatic prompt replay, fabricated successful completion or graceful settlement.

## Validation

Offline tests run deterministic native fixture subprocesses over real listeners. The shared Antigravity provider suite now uses the owned network path. Borrowed-service tests cover authenticated tools/questions/approval, private server authentication, independent sessions, admission, accounting, output streaming, malformed/disconnected peers, blocked stdin/backlog overflow, cancellation during native verification/initialization and unanswered DELETE. These fixtures establish transport/conformance, not credentials, entitlements or real model behavior.

Live validation is separately opt-in and uses prepared pinned native credentials without installation or login:

```sh
UNIVERSAL_LIVE_ANTIGRAVITY=1 UNIVERSAL_LIVE_DIR=/private/native-runtime \
  go test -run '^TestLiveSmokeAntigravity$' -count=1 .
```

For an independently running service, set `UNIVERSAL_LIVE_ANTIGRAVITY_ENDPOINT`, `UNIVERSAL_LIVE_ANTIGRAVITY_TOKEN` and optionally `UNIVERSAL_LIVE_ANTIGRAVITY_WORKDIR`. This smoke uses Go MCP tools and requires shared loopback reachability. Remote forwarding needs an embedding-specific hook. Live validation was not run for this migration; production TLS deployment is not certified by fixtures. The existing release-only authenticated integration test remains separately configured.
