# Recovery conformance evidence map

This map reconstructs 29 families from the published contracts in [#44](https://github.com/dk-code-factory/universal-ai-sdk/issues/44),
[#20](https://github.com/dk-code-factory/universal-ai-sdk/issues/20) and their children.
The original private R01–R29 definitions referenced by #123 were unavailable after
searching repository and published issue/PR evidence. C01–C29 below are new local
labels, **not verified equivalents of that unavailable numbering**. This records
the known contract and the provenance gap without asserting private requirements
were checked. Parent closure needs its own audit of these published obligations.

## Delivered child pins

All pins below are merged commits; test selectors describe the integrated tree,
not an assertion that every later regression test existed at the initial pin.

| Child | Delivery | Merge commit |
| --- | --- | --- |
| #112 inert allocation | [PR127](https://github.com/dk-code-factory/universal-ai-sdk/pull/127) | `1b3270de0216585883e02a2b2e5ebc3f65755dff` |
| #113 preparation | [PR145](https://github.com/dk-code-factory/universal-ai-sdk/pull/145) | `947a3740e9cddd0011ed1cbad8fd9bd766bb530d` |
| #114 exact cohort | [PR147](https://github.com/dk-code-factory/universal-ai-sdk/pull/147) | `73a52c4c1519f30627f16c284d683a34a876ac48` |
| #115 immutable history | [PR164](https://github.com/dk-code-factory/universal-ai-sdk/pull/164) | `9175edda45d907358e02a5344e45cc2bb483ea3e` |
| #116 physical uncertainty | [PR186](https://github.com/dk-code-factory/universal-ai-sdk/pull/186) | `a34a5f5119b3b34893d2c7e9ca7e0d7f64b4f791` |
| #117 original lifetime | [PR187](https://github.com/dk-code-factory/universal-ai-sdk/pull/187) | `95ea700b398d28baf4f7347bbd334a9f1b144657` |
| #118 current authority | [PR188](https://github.com/dk-code-factory/universal-ai-sdk/pull/188) | `9c81baef9063e5f157e1b34a5c6b59aa2ec05470` |
| #119 atomic activation | [PR189](https://github.com/dk-code-factory/universal-ai-sdk/pull/189) | `576b76cddb41b11a9af8082bf144a82f17526d5b` |
| #120 exact dispositions | [PR202](https://github.com/dk-code-factory/universal-ai-sdk/pull/202) | `c477a5fff0af160030079f6480af1ba58a2fbd03` |
| #121 fresh continuation | [PR203](https://github.com/dk-code-factory/universal-ai-sdk/pull/203) | `5fa8a1c76dc2937f8f415a17aff20adc5da1c3ed` |
| #122 boundaries/durability | [PR204](https://github.com/dk-code-factory/universal-ai-sdk/pull/204) | `55587bca66c1de95404dbae48513d3ad8130c85a` |
| #123 public recipes/map | This delivery | Record reviewed head, CI and merge pin in its PR. |

## Published contract families

Root test names below are exact selectors or explicit file families. Run the full
suite, including existing collaboration and spending tests; the new public tests
alone do not establish parent conformance. Construction-order parameterization
is present in reservation, history, authority, Resume, disposition and continuation
fixtures. `TestCheckpointPublicRecoveryRecipe` and `TestCheckpointPublicInstalledProfiles`
add public consumers in both modes with content disabled/enabled. Nil journal,
limits, accounting, inputs and optional owners retain their separate tests.

| Family | Required behavior | Deterministic evidence |
| --- | --- | --- |
| C01 | Unchanged Backend, positional Task, comparable statuses and public consumer API | `checkpoint_api_external_test.go`; both downstream scripts; `TestCheckpointPublicRecoveryRecipe` |
| C02 | Nil journal remains ordinary; allocation/preparation consumes no work | `TestCheckpointRuntimeDefaultOffAndNoExtraNativeWork`, `TestCheckpointPreparationPublicOwnerIsInert`; `collaboration_preparation_test.go` |
| C03 | Strict version/features/schema, bounded source and native opt-in rejection | `TestCheckpointPreparationStrictPublicSourceReads`, `TestCheckpointPreparationBindingsRemainDescriptiveAndNativeOff`, `TestCheckpointPublicInstalledProfiles` |
| C04 | Source bytes and durability evidence have exact immutable identity | `TestCheckpointPreparationDurabilityIsExactAndFrozen`, `TestCheckpointRecoveryLaterDurabilityIsExplicit` |
| C05 | Complete exact alias/source/current identity and roles; no stale substitution | `TestCheckpointReservationRejectsCompleteSetAtomically`, `TestCheckpointReservationSourceRolesAndHistoricalReadCompatibility` |
| C06 | Started idle prepared candidates reserved atomically; exclusive borrowed leases | `TestCheckpointReservationCompletePublicCandidatesAndNoAuthority`, `TestCheckpointReservationActualReturnAndStaleReadset` |
| C07 | Current host validators outside native slots; cancellation joins physical return | `TestCheckpointRecoveryLatePolicyRetainsBorrowedOwner`, `TestCheckpointContinuationPolicyRaceHasNoNativePermit` |
| C08 | Immutable terminal/completed history never runs or republishes | `TestCheckpointHistoryActualStatusDoesNotRepublish`, `TestCheckpointResumeActualCompletedAndExactRetry` |
| C09 | Original participant/task/assignment/epoch attribution and replaced history | `TestCheckpointPhysicalActualH1Lineage`, `TestCheckpointRecoveryLegacyTaskEvidenceRequiresExactUniqueSlot` |
| C10 | Partial outcomes, omissions, accounting unknowns remain descriptive | `TestCheckpointHistoryContentOffEmptyAndMoney`, `TestCheckpointResumeMetadataOmissions` |
| C11 | Accepted/claimed/pending physical operations and independent fences survive | `TestCheckpointPhysicalPhasesAndIndependentDomains`, `TestCheckpointPhysicalExactEpochAndPostCutUnknown` |
| C12 | Effects/callbacks/liveness/replacement are never automatically replayed | `TestCheckpointResumeCallbackEvidenceLoss`, `TestCheckpointResumeWrappedEffectEvidenceLoss`, `TestCheckpointResumeLivenessEvidenceLoss` |
| C13 | Original absolute work/root and room elapsed time never reset | `TestCheckpointLifetimeStageCountsAndAbsoluteBoundaries`, `TestCheckpointLifetimeStageRoomElapsedAndOrder` |
| C14 | Accepted-attempt/count/repair/ping/escalation budgets stay original | `TestCheckpointCapacityDefaultActual500`, `TestCheckpointContinuationLivenessHistory`, `TestCheckpointLifetimeStageLogicalRetirementKeepsPhysicalPing` |
| C15 | Source spending descriptive; actual rebound financial domain remains owner | `TestCheckpointLifetimeStageOriginalAndSeparateFinancialDomains`, `TestCheckpointContinuationActualParentChildFinancialDomain`; financial table below |
| C16 | Known source policies match current implementations and semantic versions | `TestCheckpointPreparationCallerIdentityCannotFillUnknownSourceSemantics`, `TestCheckpointAuthorityCurrentImplementationsAndTerminalInterpretation` |
| C17 | Fresh grants/catalogs, explicit host approval and content visibility | `TestCheckpointAuthorityActualGrantsVisibilityAndContentOff`, `TestCheckpointResumePublicReplacementConfiguration` |
| C18 | Complete exact routing records; no stale or unauthorized recipient delivery | `TestCheckpointAuthorityActualExactDeliveryRecipients`, `TestCheckpointResumePeerDeliveryAndLostEvidence` |
| C19 | Supported Room/Connection/review and Pipeline graph/policy profiles | `TestCheckpointPublicInstalledProfiles`, `TestCheckpointResumeConnectionHistory`, `TestCheckpointResumeCanonicalPipeline`, `TestCheckpointResumePipelineSelectionEvidenceLoss` |
| C20 | Host status distinct from native answers/reports/supervisor proposals | `TestCheckpointResumeActualMultiAssigneeReportsTimersAndCounts`, `TestCheckpointAuthorityPendingCoordinatorAndSupervisorStayData`, `TestCheckpointPublicInstalledProfiles` |
| C21 | Atomic Resume and retries; changed payload fails without partial activation | `TestCheckpointResumeConcurrentExactRetryAndChangedPayloads`, `TestCheckpointResumeFinalCancellationClosureAndReadset` |
| C22 | Real old-runtime exclusion acquired/held; expiry and failure release correctly | `TestCheckpointResumeExclusionAcquisitionCancellation`, `TestCheckpointResumeAcquisitionContextRemainsLiveUntilShutdown`, public recipe |
| C23 | Exact revision/evidence checked dispositions; independent blockers remain | `TestCheckpointDispositionRejectsStaleAndIncomplete`, `TestCheckpointDispositionIndependentOutcomesAndRecheck` |
| C24 | Disposition cannot rewrite original facts, settle live work, or approve status | `TestCheckpointDispositionPreservesTerminalAndLiveOwners`, `TestCheckpointDispositionExactAtomicAndRetry` |
| C25 | Separate new content, exact slot/incarnation; terminal/unresolved cannot continue | `TestCheckpointContinuationExplicitFreshOnce`, `TestCheckpointContinuationPreacceptRejections`, `TestCheckpointContinuationTerminalAndOriginalLimits` |
| C26 | Ordinary FIFO/dependencies/native serialization; fresh typed pipeline cohort | `TestCheckpointContinuationOriginalFIFOAndFailure`, `TestCheckpointContinuationPipelineFreshInputsAndEpochs` |
| C27 | Finite independent bounds and protected accepted terminal credit | `checkpoint_recovery_conformance_test.go`, `checkpoint_capacity_test.go`; detailed [boundary map](checkpoint-recovery-validation.md) |
| C28 | Backpressure fails clearly; snapshots retain results; caller inputs stay open | `TestCheckpointRecoveryAbandonedOutputsAndInputOwnership`, `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger` |
| C29 | Close joins real native/callback/policy/ledger owners; borrowed agents and stores remain caller-owned; later durability explicit | `TestCheckpointRecoveryLatePolicyRetainsBorrowedOwner`, `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`, `TestCheckpointRecoveryLaterDurabilityIsExplicit`, public recipe |

## Financial subfamilies

All 16 original `TestSpending*` tests in `budget_test.go` remain required. They
exercise the same owners used by fresh recovered tasks. This table identifies
the recovery bridges; it does not substitute them for the original tests.

| Original spending suffixes | Integrated recovery evidence |
| --- | --- |
| `ConcurrentRunAndNamedReservations`; `JointScopeRollbackAndStableName` | `TestCheckpointContinuationActualParentChildFinancialDomain`: actual parent 7 + child 3, separate same-name runs, limits nil/enabled. |
| `SettlesBeforeReleasedPermitsAndSlowRecord`; `EligibilityInCallbackAndSlowTerminalPublication` | `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`, `TestCheckpointCallbackHeldCancellationAndReentry`. |
| `UnknownPoliciesPreservePartialValues`; `EstimatedAndReportedValuesAreIndependent` | `TestCheckpointRecoveryFreshFinancialValuations`, `TestCheckpointLifetimeStageSelectedMoneyIsReadOnly`: nil/partial/known costs and both valuations. |
| `CancellationBeforeAndAfterModelWork`; `AdmissionCancelCloseAndGrantRace` | `TestCheckpointNativeQueuedCancellationAccounting`, `TestCheckpointResumeFinalCancellationClosureAndReadset`, `TestCheckpointContinuationPolicyRaceHasNoNativePermit`. |
| `BackendAndSchemaFailuresStillSettle` | `TestCheckpointRecoveryFreshFinancialValuations`: incurred accounting survives both actual failures. |
| `PersistenceFailureAndRunFiltering` | `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`: actual failed append, memory/disk distinction, run filtering/reload. |
| `BoundaryPrecisionOvershootAndConfiguration`; `LargeActualSumsCannotOverflowAdmission` | Original exact arithmetic tests plus `TestCheckpointRecoveryFreshFinancialValuations` for recovered overshoot. |
| `ContentRejectionQueueAndAcceptedDenial` | `TestCheckpointContinuationActualParentChildFinancialDomain`, `TestCheckpointContinuationTerminalAndOriginalLimits`: accepted denial one row; preaccept rejection none. |
| `CumulativeOwnershipAndNoCallBaseline`; `ReportedCumulativeResetRemainsUnknown` | Original cumulative tests plus `TestCheckpointPhysicalIndependentObservationStreams`, `TestCheckpointResumeOldCutAfterRealPostCutEffect`: imported amounts stay descriptive, no native replay. |
| `NoLimitsPreservesUnknownAccountingAndQueryIsPure` | `TestCheckpointHistoryContentOffEmptyAndMoney`, `TestCheckpointContinuationExplicitFreshOnce`, public recipe. |

## Final verification and remaining source limitations

The module currently requires Go 1.27.5. [PR201](https://github.com/dk-code-factory/universal-ai-sdk/pull/201)
superseded #123's older Go1.22 compile criterion with latest-stable-only CI and
`GOTOOLCHAIN=local`. This delivery preserves that later policy and source-level
compatibility fixtures. **Go1.22 compilation is not claimed or passed.** The
unavailable original R numbering and older compiler criterion remain explicit
source limitations for the parent audit; neither is hidden by green tests.

Use the installed Go 1.27.5 binary on PATH with `GOTOOLCHAIN=local`. On the final
reviewed head, record each command's result separately in the delivery PR:

```sh
go test -count=1 -timeout=20m -skip '^TestCheckpointCapacityDefaultActual500$' ./...
go test -count=1 -timeout=20m -run '^TestCheckpointCapacityDefaultActual500$' .
GORACE=atexit_sleep_ms=0 go test -race -count=1 -timeout=20m -skip '^TestCheckpointCapacityDefaultActual500$' .
# Supporting packages are a separate race run, as in CI.
go list ./... | sed '\|^github.com/dkropachev/universal-ai-sdk$|d' | xargs go test -race -count=1 -timeout=20m
go vet ./...
./scripts/check-downstream.sh
./scripts/check-data-downstream.sh
./scripts/check-data-examples.sh
./scripts/check-collaboration-examples.sh
COLLAB_EXAMPLE_RACE=1 GORACE=atexit_sleep_ms=0 ./scripts/check-collaboration-examples.sh
CGO_ENABLED=0 go build ./...
go mod verify
```

Together, the first two commands cover the complete normal suite. The third and
fourth cover the complete race suite except the dedicated actual-500 stress test.
CI repeats root race, supporting race and actual-500 on separate runners. The
new recovery main adds four executions to the offline collaboration checker.
No authenticated live provider validation is authorized or implied. Record the
independent review cycles, exact CI head/run and merge result before parent closure.
This delivery does not close #44 or #20 or equate native support with fake tests.
