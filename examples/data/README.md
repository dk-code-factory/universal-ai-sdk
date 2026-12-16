# Offline typed data examples

Run from the repository root. All examples use deterministic callbacks or a
scripted SDK backend; no credentials or model calls are required. Git examples
require a local Git executable; the concurrent example requires Linux local file
storage. Temporary repositories and stores are removed on exit.

| Command | Demonstrates |
|---|---|
| `go run ./examples/data/pr-decisions` | Typed PR key/value, role-specific tools, exact single-tool prompt reference, ordinary SDK agent and accounting, read-own-writes |
| `go run ./examples/data/repository-rules` | Git sources, managed ingestion/guard profiles, two branches, shared builds, poll/watch interest, source rule removal |
| `go run ./examples/data/external-contributor` | Write-only tools, missing-source repair, semantic conflict, exact host approval, concurrent-update revalidation |
| `go run ./examples/data/composition` | Deterministic typed mapping, captured upstream contract/snapshot, retained provenance |
| `go run ./examples/data/concurrent-workflows` | Two processes, duplicate refresh suppression, all three read modes, stale writer rejection, named snapshot pin |
| `go run ./examples/data/retention` | Durable decisions versus cached rules, history collection, named pins, budget exhaustion |

`./scripts/check-data-examples.sh` compiles and runs every example with bounded
process groups and output assertions. Set `DATA_EXAMPLE_RACE=1` to instrument
them with the race detector. `./scripts/check-data-downstream.sh` builds and runs
a separate consumer module using only public APIs.

See [the full data reference](../../docs/data-pipelines.md).
