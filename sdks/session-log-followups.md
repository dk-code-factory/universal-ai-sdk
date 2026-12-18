# Session logging integration backlog

The current change delivers the provider-neutral manager/recorder contract and
OpenCode integration using the existing ACP transport. Keep these follow-ups in
separate provider issues and PRs. Do not advertise capabilities until native
export, ownership and cleanup have reviewed evidence and deterministic tests.

## Shared OpenCode server

Add a caller-owned `OpenCodeServerPool`, optionally attached to `SDKRuntime`.
Server-pool ownership is independent of the session-log manager. Keep the
existing isolated ACP path when no pool is configured.

Use authenticated `serve --stdio --hostname 127.0.0.1 --port 0` processes with
private disk state and reference-counted agent leases. OpenCode 2.5.1 ACP cannot
attach using `--server`; implement sharing through native HTTP/event transport.
Group by effective execution configuration and credential source. Instructions,
permissions and directory-scoped MCP bindings that conflict require separate
groups.

Route output, tools, approvals, cancellation and accounting by native session,
while exposing only SDK agent/task identities. Closing or canceling one agent
must leave other sessions operational. Export session archives through the
pooled server using the existing manager contract and formats. Crashes lose the
affected conversations without automatic replay. Shutdown waits for owned
processes before removing their storage.

Test concurrent session routing, independent cancel/close, conflicting tool
configurations, startup races, lease release and server failure. Preserve
provider/model selection, instructions, permissions and accounting. Keep any
model-consuming live checks explicitly opt-in.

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
