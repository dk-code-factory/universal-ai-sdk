# Checkpoint acceptance matrix

Parent #43 retains the complete acceptance contract. These test families cover
the integrated implementation, including its separately delivered children.
Test names below are selectors, not claims that a check was executed. Record the
actual final commit and successful commands in the delivery PR before closure.

| Acceptance family | Deterministic evidence in repository root |
| --- | --- |
| Atomic readback and committed terminal outcomes | `TestCheckpointJournalAtomicCutsStaleStagesAndCopies`, `TestCheckpointDocumentProductionRoundTripAndBinding`, `TestCheckpointDocumentTerminalWorkOutcomeFrozen` |
| Public admission versus durable receipts | `TestCheckpointRuntimeStoreConstructionAndPostDone`, `TestCheckpointPublicStoreActualReceiptLoss`; offline `checkpoint` main |
| Content off and explicit bounded inclusion | `TestCheckpointScalarContentOffDoesNotInspectOrRetainPayloads`, `TestCheckpointScalarMetadataUsesExactAllowlist`, all `TestCheckpointConformance` cases |
| Native secrets and inert authority | `TestCheckpointConformancePrivateNativeState`, `TestCheckpointConformanceGrantAuthority`, `TestCheckpointPublicStoreOwnershipAndInertness` |
| Faults before/during/after atomic publication | `TestCheckpointPublicStoreActualPrepublicationFaults`, `TestCheckpointPublicStoreActualUncertainPublication`, `TestCheckpointPublicStoreActualConfirmationFaults`, `TestCheckpointCrashCommitBoundaries` |
| Lost receipt, reopen and exact confirmation | `TestCheckpointPublicStoreActualReceiptLoss`, `TestCheckpointStoreReopenIsUnconfirmedAndStrict`, `TestCheckpointStoreRenameFailureCannotConfirmOldBytes` |
| Corruption, truncation, version/schema and canonical bytes | `TestCheckpointFormatRejectsIncompatibleAndCorruptData`, `TestCheckpointDocumentStrictSchemaAndCorruption`, `TestCheckpointCrashCorruptionNeverFallsBackToTemporary` |
| Independent destinations, concurrent writers, lineage/CAS | `TestCheckpointRuntimeStoreConstructionAndPostDone`, `TestCheckpointStoreCommitCASAndImmutableReceipts`, `TestCheckpointCrashCrossProcessExclusion` |
| Safe paths, descriptors and platform behavior | `checkpoint_fs_linux_test.go`, `checkpoint_store_linux_test.go`, `checkpoint_runtime_store_external_test.go`; non-Linux implementations return Unsupported |
| Coherent original owners and concurrent captures | `TestCheckpointCaptureMissingOwnerAndLimits`, `TestCheckpointCaptureOverlappingCutsAndLineage`, `TestCheckpointCaptureRealOwners`, `TestCheckpointCaptureContextOutsideLocks` |
| Atomic routed decisions and read sets | `checkpoint_coordinator_commit_test.go`, `checkpoint_conformance_test.go`, `checkpoint_delivery_test.go` |
| Admitted/routed/replaced/terminal causal histories | `checkpoint_record_graph_test.go`, `checkpoint_replacement_commit_test.go`, `checkpoint_pipeline_test.go`, `checkpoint_history_test.go` |
| Logical terminal state versus physical completion | `checkpoint_native_test.go`, `checkpoint_callback_test.go`, `checkpoint_ownership_test.go`, `checkpoint_liveness_handler_test.go`, `checkpoint_lifetime_test.go` |
| Protected terminal capacity and finite independent limits | `checkpoint_capacity_test.go`, `checkpoint_journal_test.go`, `checkpoint_record_test.go`, `checkpoint_scalar_test.go`; actual-500 capacity test |
| Sole accounting owner, partial/unknown spending, inert post-Done reads | `checkpoint_native_test.go`, `checkpoint_runtime_store_external_test.go`, `checkpoint_history_test.go` |
| Existing Agent/Backend and positional-option compatibility | Full suite, external-package tests, `scripts/check-downstream.sh`, `scripts/check-data-downstream.sh` |
| Caller input ownership and SDK output/Close lifecycle | `checkpoint_owners_test.go`, `checkpoint_public_store_test.go`, full workload/collaboration suite |

Run from the repository root with supported Go and Linux filesystem storage:

```sh
go test -count=1 ./...
GORACE=atexit_sleep_ms=0 go test -race -count=1 -p 1 -skip '^TestCheckpointCapacityDefaultActual500$' ./...
go vet ./...
./scripts/check-downstream.sh
./scripts/check-data-downstream.sh
./scripts/check-data-examples.sh
./scripts/check-collaboration-examples.sh
COLLAB_EXAMPLE_RACE=1 GORACE=atexit_sleep_ms=0 ./scripts/check-collaboration-examples.sh
```

The normal command includes `TestCheckpointCapacityDefaultActual500`. CI runs
that unchanged capacity test separately before its race suite. Splitting it from
the race command avoids multiplying a capacity stress workload by race overhead;
the other checkpoint tests still run under the race detector. `GORACE` matches
CI and removes the race runtime's process-exit sleep from native subprocess
fixtures; race detection remains enabled. Offline examples
use finite process/context deadlines and cooperative fake backends. No
authenticated provider check is required or silently started.

After issue #110 merges, repeat the integrated commands against the merged tree
and reconcile every parent checkbox with its delivered PR and evidence. Parent
closure requires those successful results and all original acceptance families.
