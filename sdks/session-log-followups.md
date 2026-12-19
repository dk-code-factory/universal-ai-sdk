# Session logging integration backlog

The provider-neutral manager/recorder contract and OpenCode native HTTP/SSE
integration are implemented. [OpenCode](opencode.md) supports private per-agent
servers and explicitly caller-managed endpoints, including native session
archives. The following pooling work remains separate; it is not a delivered
capability of the current adapter.

## SDK-managed OpenCode server pool

A future caller-owned `OpenCodeServerPool` could group compatible effective
execution configurations and credential sources, with reference-counted leases.
The current default owns one private server per agent; configured endpoints are
owned by their caller. Native MCP catalogs are location scoped, and instructions,
permissions, credential sources and tool configuration need explicit isolation
contracts before a shared SDK-owned pool can replace private executions.

Any pool must preserve session routing, independent cancellation/close, archives,
private state cleanup, provider/model selection and accounting without replay.
Keep model-consuming checks explicitly opt-in.

## Codex native logging integration

Use the shared SDK recorder today. Separately review a supported native-session
export mechanism, isolated execution state, credential handling and cleanup for
owned and borrowed servers. Keep native archive selection explicitly unsupported
until that contract is implemented and tested. Do not export the complete native
state directory or silently add resume/import.

## Claude native logging integration

Use the shared SDK recorder today. Separately review native-session export,
credential/configuration separation, native forks and cleanup. Establish how
archives handle in-progress output and partial errors, and test ownership across
concurrent agents before enabling native archive selection.

## Antigravity native logging integration

Use the shared SDK recorder today. Separately review supported native export,
execution-state isolation, keyring/credential ownership and cleanup. Preserve
permissions, accounting and native-child attribution, with subprocess and race
tests before enabling native archive selection.
