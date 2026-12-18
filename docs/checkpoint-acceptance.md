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
GORACE=atexit_sleep_ms=0 go test -race -count=1 -skip '^TestCheckpointCapacityDefaultActual500$' ./...
go vet ./...
./scripts/check-downstream.sh
./scripts/check-data-downstream.sh
./scripts/check-data-examples.sh
./scripts/check-collaboration-examples.sh
COLLAB_EXAMPLE_RACE=1 GORACE=atexit_sleep_ms=0 ./scripts/check-collaboration-examples.sh
```

The normal command includes `TestCheckpointCapacityDefaultActual500`. CI runs
that unchanged capacity test in a separate job alongside its race suite.
Splitting it from the race command avoids multiplying a capacity stress workload
by race overhead; the other checkpoint tests still run under the race detector. `GORACE` matches
CI and removes the race runtime's process-exit sleep from native subprocess
fixtures; race detection remains enabled. Offline examples
use finite process/context deadlines and cooperative fake backends. No
authenticated provider check is required or silently started.

The verification record below identifies the integrated commit tested after
issue #110 merged and reconciles the delivered children. Parent closure requires
the successful integrated checks and every original acceptance family above.

## Merged D1 verification

Verified implementation: [`6c6dd16b612246db0a7d83da5a5757ad0f3a6df0`](https://github.com/dk-code-factory/universal-ai-sdk/commit/6c6dd16b612246db0a7d83da5a5757ad0f3a6df0),
the merged #110 delivery in PR #184. This record concerns checkpoint capture,
journal validation and explicit storage. Explicit recovery remains tracked in #44.

| Check on the merged tree | Result |
| --- | --- |
| Full normal suite, including actual-500 | Passed; root 82.334s, collab 9.360s, data 14.093s |
| Full race suite (packages serialized in this historical run) | Passed; root 148.682s, collab 36.909s, data 33.418s |
| Vet | Passed |
| Both downstream compilation scripts | Passed |
| Data example checker | Passed, six actual mains |
| Collaboration checker | Passed, eleven mains in twelve executions |
| Collaboration checker with race detection | Passed, the same twelve executions |

All child deliveries below are merged and their issues are closed. The acceptance
families above remain the source map for the original parent contract. These
checks use deterministic fixtures and cooperative offline backends; they do not
claim authenticated native-provider validation or automatic recovery.

| Child issue | Merged delivery |
| --- | --- |
| [#125](https://github.com/dk-code-factory/universal-ai-sdk/issues/125) | [126](https://github.com/dk-code-factory/universal-ai-sdk/pull/126) |
| [#77](https://github.com/dk-code-factory/universal-ai-sdk/issues/77) | [111](https://github.com/dk-code-factory/universal-ai-sdk/pull/111) |
| [#132](https://github.com/dk-code-factory/universal-ai-sdk/issues/132) | [133](https://github.com/dk-code-factory/universal-ai-sdk/pull/133) |
| [#78](https://github.com/dk-code-factory/universal-ai-sdk/issues/78) | [130](https://github.com/dk-code-factory/universal-ai-sdk/pull/130) |
| [#79](https://github.com/dk-code-factory/universal-ai-sdk/issues/79) | [135](https://github.com/dk-code-factory/universal-ai-sdk/pull/135) |
| [#80](https://github.com/dk-code-factory/universal-ai-sdk/issues/80) | [137](https://github.com/dk-code-factory/universal-ai-sdk/pull/137) |
| [#81](https://github.com/dk-code-factory/universal-ai-sdk/issues/81) | [129](https://github.com/dk-code-factory/universal-ai-sdk/pull/129) |
| [#82](https://github.com/dk-code-factory/universal-ai-sdk/issues/82) | [131](https://github.com/dk-code-factory/universal-ai-sdk/pull/131) |
| [#83](https://github.com/dk-code-factory/universal-ai-sdk/issues/83) | [134](https://github.com/dk-code-factory/universal-ai-sdk/pull/134) |
| [#84](https://github.com/dk-code-factory/universal-ai-sdk/issues/84) | [136](https://github.com/dk-code-factory/universal-ai-sdk/pull/136) |
| [#85](https://github.com/dk-code-factory/universal-ai-sdk/issues/85) | [138](https://github.com/dk-code-factory/universal-ai-sdk/pull/138) |
| [#86](https://github.com/dk-code-factory/universal-ai-sdk/issues/86) | [141](https://github.com/dk-code-factory/universal-ai-sdk/pull/141) |
| [#87](https://github.com/dk-code-factory/universal-ai-sdk/issues/87) | [142](https://github.com/dk-code-factory/universal-ai-sdk/pull/142) |
| [#88](https://github.com/dk-code-factory/universal-ai-sdk/issues/88) | [143](https://github.com/dk-code-factory/universal-ai-sdk/pull/143) |
| [#89](https://github.com/dk-code-factory/universal-ai-sdk/issues/89) | [146](https://github.com/dk-code-factory/universal-ai-sdk/pull/146) |
| [#90](https://github.com/dk-code-factory/universal-ai-sdk/issues/90) | [148](https://github.com/dk-code-factory/universal-ai-sdk/pull/148) |
| [#91](https://github.com/dk-code-factory/universal-ai-sdk/issues/91) | [150](https://github.com/dk-code-factory/universal-ai-sdk/pull/150) |
| [#92](https://github.com/dk-code-factory/universal-ai-sdk/issues/92) | [151](https://github.com/dk-code-factory/universal-ai-sdk/pull/151) |
| [#93](https://github.com/dk-code-factory/universal-ai-sdk/issues/93) | [180](https://github.com/dk-code-factory/universal-ai-sdk/pull/180) |
| [#94](https://github.com/dk-code-factory/universal-ai-sdk/issues/94) | [157](https://github.com/dk-code-factory/universal-ai-sdk/pull/157) |
| [#95](https://github.com/dk-code-factory/universal-ai-sdk/issues/95) | [158](https://github.com/dk-code-factory/universal-ai-sdk/pull/158) |
| [#96](https://github.com/dk-code-factory/universal-ai-sdk/issues/96) | [160](https://github.com/dk-code-factory/universal-ai-sdk/pull/160) |
| [#97](https://github.com/dk-code-factory/universal-ai-sdk/issues/97) | [162](https://github.com/dk-code-factory/universal-ai-sdk/pull/162) |
| [#98](https://github.com/dk-code-factory/universal-ai-sdk/issues/98) | [163](https://github.com/dk-code-factory/universal-ai-sdk/pull/163) |
| [#99](https://github.com/dk-code-factory/universal-ai-sdk/issues/99) | [165](https://github.com/dk-code-factory/universal-ai-sdk/pull/165) |
| [#100](https://github.com/dk-code-factory/universal-ai-sdk/issues/100) | [166](https://github.com/dk-code-factory/universal-ai-sdk/pull/166) |
| [#101](https://github.com/dk-code-factory/universal-ai-sdk/issues/101) | [172](https://github.com/dk-code-factory/universal-ai-sdk/pull/172) |
| [#102](https://github.com/dk-code-factory/universal-ai-sdk/issues/102) | [173](https://github.com/dk-code-factory/universal-ai-sdk/pull/173) |
| [#103](https://github.com/dk-code-factory/universal-ai-sdk/issues/103) | [174](https://github.com/dk-code-factory/universal-ai-sdk/pull/174) |
| [#104](https://github.com/dk-code-factory/universal-ai-sdk/issues/104) | [177](https://github.com/dk-code-factory/universal-ai-sdk/pull/177) |
| [#105](https://github.com/dk-code-factory/universal-ai-sdk/issues/105) | [178](https://github.com/dk-code-factory/universal-ai-sdk/pull/178) |
| [#106](https://github.com/dk-code-factory/universal-ai-sdk/issues/106) | [179](https://github.com/dk-code-factory/universal-ai-sdk/pull/179) |
| [#107](https://github.com/dk-code-factory/universal-ai-sdk/issues/107) | [181](https://github.com/dk-code-factory/universal-ai-sdk/pull/181) |
| [#108](https://github.com/dk-code-factory/universal-ai-sdk/issues/108) | [182](https://github.com/dk-code-factory/universal-ai-sdk/pull/182) |
| [#109](https://github.com/dk-code-factory/universal-ai-sdk/issues/109) | [183](https://github.com/dk-code-factory/universal-ai-sdk/pull/183) |
| [#110](https://github.com/dk-code-factory/universal-ai-sdk/issues/110) | [184](https://github.com/dk-code-factory/universal-ai-sdk/pull/184) |
