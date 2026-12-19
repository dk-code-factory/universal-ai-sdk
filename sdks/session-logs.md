# Session logs

`Options.SessionLogManager` is a content-storage API shared by all backends.
Omitting it uses `DiscardSessionLogManager`: no log files, content buffers, timers
or native history exports. Task results, findings and accounting remain available
through their existing APIs. Logging does not enable resume or import.

```go
logs, err := agents.NewFileSessionLogManager(agents.FileSessionLogOptions{
    Root: "/absolute/private/session-logs",
    // Defaults: SDK JSONL, one-minute flush interval, 1 MiB aggregate buffer,
    // return-error policy, {run_id}/{agent}/{agent_id}.{format} filenames.
})
if err != nil {
    return err
}
team, err := agents.New(agents.Options{
    Backend: &agents.SDKRuntime{Directory: "/absolute/private/runtime"},
    SessionLogManager: logs,
    Agents: map[string]agents.AgentConfig{
        "reviewer": {Provider: agents.OpenCode, Model: "provider/model"},
    },
})
if err != nil {
    return err
}
defer team.Close() // Closes each agent's log, preserving the borrowed manager.
```

One caller-owned manager can serve simultaneous agents with the same name and
several orchestrators. Each agent owns a separate handle; run and logical agent
IDs distinguish them. Closing an orchestrator leaves the manager usable elsewhere.
There is no manager-level shutdown to coordinate. Explicitly close agents and
orchestrators to flush the last records and archive before backend cleanup.

## File selection and paths

`SessionLogFileOptions.Formats` is a bitset: `SessionLogSDK`,
`SessionLogNative`, or both. Zero means SDK JSONL. Native export is currently
reviewed only for OpenCode. Selecting native format for another backend fails
with `ErrUnsupportedFeature` under the default return-error policy.

```go
logs, err := agents.NewFileSessionLogManager(agents.FileSessionLogOptions{
    Root: "/absolute/private/session-logs",
    FlushInterval: time.Minute,
    BufferLimit: 1 << 20,
    Select: func(meta agents.SessionLogMetadata) (*agents.SessionLogFileOptions, error) {
        if meta.Agent == "ephemeral" {
            return nil, nil // Discard; creates no log artifacts.
        }
        formats := agents.SessionLogSDK
        if meta.Provider == agents.OpenCode {
            formats |= agents.SessionLogNative
        }
        return &agents.SessionLogFileOptions{
            Formats: formats,
            Pattern: "{run_id}/{provider}/{agent}/{agent_id}.{format}",
        }, nil
    },
})
```

Selection receives immutable metadata: run ID, logical agent ID, agent name,
provider, configured model, working directory, creation time and fork lineage.
It receives no environment, instructions, tools, credentials, callback functions
or native session IDs. The callback runs outside manager locks and must be safe
for concurrent calls. Returned file options replace the manager's default file
options; returning nil discards the session.

`Root` is required. `Pattern` defaults to
`{run_id}/{agent}/{agent_id}.{format}`. Available substitutions are `{run_id}`,
`{agent}`, `{agent_id}`, `{provider}`, `{model}` and `{format}`. Format expands to
`sdk.jsonl` or `native.json`. Unsafe metadata bytes are percent-encoded into
filename components; different original labels remain distinct. The pattern must
be a relative path without empty, `.` or `..` components, backslashes or unknown
placeholders. Filesystem component-length limits still apply.

Directories created by the manager use mode 0700 and files use 0600. Existing
root/subdirectories must be private; symlink components are rejected. On Linux,
file operations are anchored to directory descriptors. Concurrent directory
mutation by unrelated processes is unsupported on other platforms. Names are
reserved exclusively, including native archive destinations before their first
export; collisions fail rather than replacing another session. Use `{format}`
when selecting both formats. A native destination can remain empty if no export
has succeeded yet.

## SDK JSONL version 1

Each line has `version`, a monotonically increasing per-session `sequence`, UTC
`time`, `type` and `data`. Task records also carry `taskId` and the existing
collaboration/work/participant correlation when present. Overlapping task events
retain their own task attribution. External native-tool events keep their
instance scope rather than acquiring the currently running task's identity.

The first `session` record contains metadata. `message.accepted` records accepted
text, text resource contents and attachment metadata (type, media type, byte
count, identifying URI/name). Local attachment paths, binary bodies and data-URI
bodies are excluded. Normalized task lifecycle, tool metadata, output and native
progress events follow. Output events are recorded when emitted and preserve the
existing `StreamOutput` opt-in. Logging does not enable additional streaming.
`task.result` always records the authoritative result when the sink is healthy:
terminal text, validated structured output, normalized spending/accounting and a
safe error category. A terminal answer can differ from the last output delta.

The SDK format excludes raw protocol frames, native stderr, tool arguments,
handler error text, approval/question payloads and native credential stores.
It is separate from diagnostic `OnEvent` delivery. Prompts, answers, text
resources and their metadata can themselves contain secrets; selecting a log
manager explicitly authorizes storing that content at the chosen private root.
Native archives retain the provider's session-export format, including native
session IDs and potentially tool transcripts and attachment content. Only select
that format when you want that broader native content surface.

## Flushing and failures

The first unsaved change schedules a flush one interval later; additional traffic
does not postpone the deadline. SDK records share one aggregate buffer limit
across the manager. Pressure flushes buffered SDK records early. An oversized
record flushes pending records first, then writes directly without occupying the
shared buffer. Scheduled flushes sync SDK files. Idle sessions schedule no
repeated writes.

Native changes advance a generation counter. Only dirty sessions export, and one
export at most runs per session. Changes during an export remain dirty for the
next window. Native exports stream to a private temporary sibling file, sync it
and atomically replace the previous archive. Failed exports leave the previous
archive intact. Explicit `SessionLog.Sync(ctx)` and orderly `Close(ctx)` flush
immediately; close is idempotent. Scheduled flushes and SDK-owned close use a
fresh 30-second context for exports. Custom managers/exporters must honor context
cancellation and concurrent calls.

Abrupt process termination can lose the most recent unsynced SDK records. Native
archives contain the latest successfully exported snapshot, which may include an
unfinished turn. Neither format is a checkpoint or an SDK resume mechanism.

The default `SessionLogReturnError` policy fails initialization if opening the
log fails, before backend initialization or model work. A later logging failure
preserves actual text, structured output and accounting, while adding
`ErrSessionLog` to an unfinished task's error when possible. Asynchronous failures
are latched for subsequent submissions and close. Completed task outcomes never
change, and failed logging never replays work or changes native settlement state.

`SessionLogReportAndContinue` leaves task outcomes unchanged. `OnError` reports
opening errors or the first failure of each sink under either policy. Callbacks
run outside manager locks; keep them quick and do not synchronously close that
handle from its callback. Failed sinks discard further records and release their
buffers. Other sessions on the same manager continue normally.

## Backend integration

Custom managers implement `Open(context.Context, SessionLogRequest)` and return
one concurrent `SessionLog` per agent. The request carries immutable metadata
and an optional `NativeSessionExporter`. Managers own formatting, file selection,
buffering, scheduling and error policy. Native exporters write to an `io.Writer`
and must never export a complete database, configuration or credential store.
The optional `BackendNativeSessionExporter` interface preserves the existing
`Backend` contract. Capability lookup precedes backend initialization; the
returned function resolves the owned session when invoked after initialization.
It may run alongside `Run` and remains usable until backend close begins.

For owned OpenCode servers, the SDK separates persistent login/configuration state
from each agent's disposable disk database. It uses supported native credential export and
stdin import, holding credentials only in memory during transfer. Session
archives use `opencode session export <owned-session-id> --standalone` with the
same private execution environment while the native server may remain active. The final
archive is attempted before releasing execution storage, including failed
startup after a session was created, cancellation and timeout. Only owned
processes and directories are cleaned; selected log destinations remain.

Caller-managed OpenCode endpoints export the owned session through authenticated
native HTTP. Their process, credentials, configuration and database remain
caller-owned. SDK-managed server pooling and native exports for other providers
remain [follow-up work](session-log-followups.md).
