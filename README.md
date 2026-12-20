# universal-ai-sdk

A Go library for workflows that coordinate Codex, Claude Code, Antigravity and OpenCode.
Your executable owns agent conversations, queues, Go tools, callbacks and accounting.
Use ordinary agents, host-controlled Rooms/Connections/Pipelines, or [typed datasets](docs/data-pipelines.md).

[![CI](https://github.com/dk-code-factory/universal-ai-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/dk-code-factory/universal-ai-sdk/actions/workflows/ci.yml)

## Start offline

Install **Go 1.27.5 or later** and Git, then run from the repository root:

```sh
git clone https://github.com/dk-code-factory/universal-ai-sdk.git
cd universal-ai-sdk
go mod download
go run ./examples/queued
```

This complete example starts an owned agent, queues a follow-up and prints its results.
Its default backend is deterministic: no provider binaries, credentials or model calls are needed.
See its [source](examples/queued/main.go), [all examples](examples/README.md),
[offline collaboration recipes](examples/collaboration/README.md) and [data examples](examples/data/README.md).

To use the library in your own Go module, run `go get github.com/dkropachev/universal-ai-sdk@main`
and import `github.com/dkropachev/universal-ai-sdk` (a version tag selects a stable module version).
The module import path differs from the repository owner.

## Opt in to live execution

Native runtimes target **Linux amd64/arm64**. Setup installs reviewed official binaries;
Node and Python are unnecessary for native execution. Use a private runtime directory and your own account:

```sh
go run ./examples/setup -dir .runtime -providers codex -login codex
go run ./examples/queued -live -runtime .runtime
```

The second command sends model work and consumes provider quota. Setup/login alone sends no model prompt.
For a machine without a browser, add `-headless` to Codex setup. Other providers have different
[authentication prerequisites](sdks/compatibility.md); Antigravity needs D-Bus and an unlocked Secret Service
keyring, while Claude headless automation needs an explicitly provisioned native OAuth token.
Credentials and OS keyrings remain provider-owned. Runtime/workspace isolation is not an OS sandbox.
See [runtime installation](docs/agents.md#native-setup-and-login) and [live examples/tests](examples/README.md).

| Provider guide | Reviewed version | Limits to check before work |
| --- | --- | --- |
| [Codex](sdks/codex.md) | 0.172.0 | Pinned app-server WebSockets; upstream labels this transport experimental. |
| [Claude Code](sdks/claude.md) | 2.1.337 | Repository-owned stream-json bridge; no native `claude serve` or device login. |
| [Antigravity](sdks/antigravity.md) | CLI 1.5.28 | ACP has no native output-schema constraint; occupancy is not billable token usage. |
| [OpenCode](sdks/opencode.md) | 2.5.1 | Billing stays unknown; explicit subscription/API guarantees and output schemas are rejected. |

Check [reviewed capabilities before Start](docs/collaboration-preflight.md). Support and cached availability
are separate; preflight does not install, authenticate or probe a provider. **All bundled adapters reject
privileged model collaboration invocation** with `ErrCollaborationOrigin`; ordinary Go tools and
[host-mediated coordination](docs/collaboration-preflight.md#a-complete-host-mediated-room-flow) remain available.
Missing usage/prices stay unknown; estimates and spending admission limits are not invoices or strict charge caps.

## Verification

Run the **fast local suite** from the repository root:

```sh
go test -count=1 -skip '^TestCheckpointCapacityDefaultActual500$' ./...
```

This runs root and supporting-package tests, including local subprocess fixtures, without model services.
Keep live-test opt-ins (`UNIVERSAL_LIVE_*` and `UNIVERSAL_OPENCODE_LIVE`) unset for offline verification.
It omits only the 500-work checkpoint stress case, which CI runs separately:

```sh
go test -count=1 -run '^TestCheckpointCapacityDefaultActual500$' .  # stress
go test -count=1 ./...                                          # full, including stress
```

[CI](.github/workflows/ci.yml) retains the stress job and separate root/supporting-package race suites,
plus formatting, vet, downstream compilation, data examples, dependency checks and a CGO-free build.
No build tags hide stress coverage. Additional executable offline checks:

```sh
./scripts/check-collaboration-examples.sh  # Linux + Python 3; no provider credentials
./scripts/check-data-examples.sh
go run ./examples/telemetry
```

See [development and release checks](docs/development.md) for test conventions and the full CI/release boundary.
Authenticated live tests are separate opt-ins and consume quota; ordinary PR CI needs no provider credentials.

## Reference guides

| Topic | Guide |
| --- | --- |
| Agent ownership, FIFO, cancellation, queue limits and lifetime task quotas | [Agents, tools and results](docs/agents.md) |
| Streaming, questions, approvals, structured output, safe errors and correlation | [Common Go contracts](docs/agents.md#go-tools-and-callbacks) |
| Ledger ownership, partial/unknown costs and spending admission | [Dollar accounting](docs/accounting.md) |
| Optional bounded export; metadata by default; host-owned event drains | [Telemetry adapter](telemetry/README.md) and [offline wiring](examples/telemetry/main.go) |
| Images/resources, content opt-in and workspace cleanup | [Content](sdks/content.md), [session logs](sdks/session-logs.md), [workspaces](sdks/workspaces.md) |
| Caller-owned channels, explicit output draining and host status authority | [Collaboration](docs/collaboration.md), [Rooms](docs/rooms.md), [Connections](docs/connections.md), [Pipelines](docs/pipelines.md) |
| Delivery, liveness, limits, tools, routing, supervisors, grants and work ownership | [Collaboration engine reference](docs/collaboration-reference.md) and [participant replacement](docs/participant-replacement.md) |
| Explicit capture, content policy, durability receipts and inert recovery | [Checkpoints](docs/checkpoints.md), [recovery recipes](docs/checkpoint-recovery-recipes.md), [acceptance matrix](docs/checkpoint-acceptance.md) |
| Keyed datasets, scoped tools, guarded proposals and retention | [Data pipelines](docs/data-pipelines.md) |
| Pinned artifacts, protocol evidence and compatibility maintenance | [Binding manifest](bindings/manifest.json), [maintenance](bindings/README.md), [compatibility](sdks/compatibility.md) |
