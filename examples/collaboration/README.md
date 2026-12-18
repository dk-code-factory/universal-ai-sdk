# Offline collaboration recipes

These are standalone consumers of the public `agents` and `collab` APIs. Each
main shows construction, fixed tool preparation, caller-owned `Start`, attachment,
inputs, routing or status policy, and observed outputs. The backend is a trusted,
cooperative offline script. No native binary, credentials, network service or
model call is needed. Supplied accounting amounts are explicitly synthetic.

Run from the repository root:

```sh
go run ./examples/collaboration/prebound
go run ./examples/collaboration/late-binding
go run ./examples/collaboration/rooms
go run ./examples/collaboration/code-coordinator
go run ./examples/collaboration/agent-coordinator
go run ./examples/collaboration/joint-status
go run ./examples/collaboration/overlap
go run ./examples/collaboration/review-revise
go run ./examples/collaboration/pipeline
go run ./examples/collaboration/streaming
go run ./examples/collaboration/checkpoint
go run ./examples/collaboration/checkpoint -content
./scripts/check-collaboration-examples.sh
```

The script executes these real mains and checks their substantive output. Each
main has a 20-second context, finite queues/history and cancellation-first joined
cleanup. The script independently bounds each `go run` process group to 75 seconds,
then requests interruption and allows five seconds for cleanup before termination.
`COLLAB_EXAMPLE_RACE=1 GORACE=atexit_sleep_ms=0 ./scripts/check-collaboration-examples.sh`
runs these same executables with the Go race detector. Go and Python 3 are needed.
The checker uses POSIX process groups and Linux `/proc` for process verification.

The checker runs eleven mains in twelve executions, including both checkpoint
content choices.

| Main | What its assertions demonstrate |
| --- | --- |
| `checkpoint` | Explicit journal/content choice, running and post-Done captures, separate admission/durability, parent CAS, caller-owned store, reopen/pending/exact confirmation and inert readback with one native/ledger owner. |
| `prebound` | Room first, `Tools` before `Start`, separate admission/event/outcome channels, refused participant claim and explicit Go acceptance. |
| `late-binding` | Generic catalog before `Start`; Room constructed later; exact `Bind` then separate `Attach`; same authority and outputs. |
| `rooms` | Bounded Room, two same-name independent instances, two work IDs, concurrent pending group/directed proposals, explicit visibility and four approved routes. |
| `code-coordinator` | Exact typed C3 decisions, stale group revision rejected without recipient task, fresh routing at native concurrency one and original deadline. |
| `agent-coordinator` | Separate schema-prepared C4 supervisor, actual C3 validation, distinct synthetic supervisor charge, rejecting and accepting Go status policies, unknown totals retained. |
| `joint-status` | Two same-text immutable reports, discussion stop, native finish, host completion and caller Agent closure remain distinct. |
| `overlap` | FIFO token retained through native finish while host approval is pending; overlap runs an independent participant while shared instances serialize. |
| `review-revise` | Genuine Connection artifact/evidence/guidance/repaired-child lineage, immutable history, explicit Go success, and zero-revision exhaustion followed by host cancellation. |
| `pipeline` | Genuine typed DAG branches, Structured/text transforms, explicit all-successful/all-settled/partial joins, retained failed partial evidence, frozen consumed inputs and independent Go root acceptance. |
| `streaming` | Two interleaved work IDs share message/block labels; full correlation keeps them separate; delta appends and message replaces; final validated result and host status stay authoritative. |

Read the [collaboration guide](../../docs/collaboration.md), [Room reference](../../docs/rooms.md)
[Connection reference](../../docs/connections.md) and [Pipeline reference](../../docs/pipelines.md) before adapting these flows.
The scripts in each main execute prepared tools only on their actual `Backend.Run`
stack. A command port in the offline script is synchronization, not a way to grant
external callers tool authority. Bundled native HTTP collaboration operations
still reject unknown work origin; these examples deliberately have no live mode.

The eleven mains cover Room, Connection, Pipeline and explicit checkpoints.
Read the [checkpoint guide](../../docs/checkpoints.md) before retaining artifacts. Pipeline callbacks transform
only declared typed inputs; they do not acquire native permits or approve root work.
