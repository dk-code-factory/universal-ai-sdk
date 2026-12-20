# Optional diagnostic export

Install this adapter explicitly; it has no effect until its callback is wired:

```go
adapter, err := telemetry.New(telemetry.Options{
    Capacity: 256,
    ShutdownTimeout: time.Second,
    Export: func(ctx context.Context, record telemetry.Record) error {
        return applicationExporter(ctx, record)
    },
})
// Handle err before using adapter.
team, err := agents.New(agents.Options{
    // Supply your existing Agents and Backend options.
    OnEvent: adapter.OnEvent,
})
```

The caller owns the adapter and exporter. Stop producers and close SDK owners,
then call `adapter.Shutdown(ctx)` and inspect its error and `adapter.Stats()`.
The [offline example](../examples/telemetry/main.go) demonstrates the complete
ownership sequence and explicitly drains collaboration admissions, outcomes and
events. Run it with `go run ./examples/telemetry`.

The queue holds at most `Capacity` records plus one callback in flight. One
worker calls the exporter serially; producers never wait for it. A full queue
drops the newest diagnostic record and increments `DroppedOverflow`. Calls after
shutdown increment `DroppedClosed`. Concurrent callbacks are safe; ordering is
queue acquisition order, not an additional execution ordering guarantee.

Metadata fields are copied and limited to `MaxFieldBytes` each (default 256).
`Event.Data` is excluded by default. `IncludeContent: true` enables only the
`text` field from SDK `output.delta` and `output.message` JSON. Malformed payloads
and payloads exceeding `MaxContentBytes` (default 4096 input JSON bytes) produce
metadata only. Unknown event types and extra fields never pass through. Raw
native frames, tool arguments, credentials and diagnostic error strings have no
projection field. Caller-supplied labels and opted-in model text can themselves
contain sensitive information: choose labels and export destinations accordingly.
This is a structural projection, not a secret detector.

Exporter errors and panics increment `ExportErrors`; their values are discarded.
`Exported` counts successful callback returns, not durable remote delivery.
`Enqueued` counts admissions to this diagnostic queue; `Pending` excludes the
active callback. No retry or additional worker is started.

Shutdown stops admission and attempts to drain. It waits for the worker until
the caller context ends or `ShutdownTimeout` expires (default one second).
Expiry detaches the pending queue without walking its records, counts them in
`DroppedShutdown` and cancels the exporter context. It returns the context error
or `context.DeadlineExceeded`. Runtime scheduling and mutex acquisition still
affect return timing; this is not a real-time guarantee.
Go cannot kill a callback that ignores cancellation. Such a callback can leave
one worker alive retaining its active record and exporter resources. Shutdown
does not wait for that callback. An in-flight callback may finish and update its
success/error count later. Subsequent shutdown calls can wait again within their
own bounds; they do not start more workers. Exporter code must honor cancellation
and must not call Shutdown synchronously from its callback.

This queue is for diagnostics only. Core `OnEvent` remains synchronous where
specified, collaboration event overflow remains fatal, and required admissions,
outcomes, spending, audit and control delivery retain their existing policies.
There is no hidden channel reader, scheduling authority or replacement for an
audit log. If an existing callback enforces required policy, compose it explicitly
with `adapter.OnEvent`; its own latency and failure semantics still apply.
Do not send required audit or control actions through the lossy exporter.

OpenTelemetry is optional: an application can translate `Record` in `Export`
using its chosen libraries. This package adds no SDK/exporter dependency and
neither configures nor shuts down an application's external telemetry provider.
