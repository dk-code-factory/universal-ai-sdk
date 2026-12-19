# Recovery conformance evidence map

This map reconstructs 29 families from the published contracts in [#44](https://github.com/dk-code-factory/universal-ai-sdk/issues/44),
[#20](https://github.com/dk-code-factory/universal-ai-sdk/issues/20) and their children.
The original private R01–R29 definitions referenced by #123 were unavailable after
searching repository and published issue/PR evidence. C01–C29 below are new local
labels, **not verified equivalents of that unavailable numbering**. This records
the known contract and the provenance gap without asserting private requirements
were checked. The parent acceptance audit below covers the published #44 obligations;
#20 retains its separate epic audit.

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
| #123 public recipes/map | [PR205](https://github.com/dk-code-factory/universal-ai-sdk/pull/205) | `f1bd14fb6adb0565511df7967e9d3cf8eb0e8e1e` |

## Parent #44 acceptance audit

The audit starts from integrated commit
`f1bd14fb6adb0565511df7967e9d3cf8eb0e8e1e`, after all twelve deliveries above.
It checks the published behavior against the actual owners and assertions, rather
than inferring completion from closed child issues. Each dependency is also merged:

| Dependency | Delivery | Merge commit | Recovery integration evidence |
| --- | --- | --- | --- |
| #7 typed errors/capabilities | [PR45](https://github.com/dk-code-factory/universal-ai-sdk/pull/45) | `a30a79efa023c5788d44fad4351689c2561ff9a6` | Public preparation errors and explicit unsupported native opt-ins; C03. |
| #43 journal/checkpoints | [PR185](https://github.com/dk-code-factory/universal-ai-sdk/pull/185) | `f716b804907b0d408caf0a13f7ec9a0a3feed97c` | Immutable source/readback, coherent recapture, explicit later durability; C04, C29 and [D1 acceptance](checkpoint-acceptance.md). |
| #40 caller-created replacement | [PR75](https://github.com/dk-code-factory/universal-ai-sdk/pull/75) | `c77321afe2cec6b22f2097eab5951f045eb5c57d` | Canonical assignment/epoch and physical owners preserve replaced lineage; C09, C11. |

The following rows correspond exactly to #44's three acceptance criteria. Test
names identify assertions in the integrated tree; validation commands and their
results belong to the final reviewed PR head.

| #44 criterion | Owner and observable evidence |
| --- | --- |
| Completed checkpoint work cannot run again through resume. | `checkpoint_resume_import.go` imports historical work into the common core; `checkpoint_continuation.go` rejects terminal work. `TestCheckpointResumeActualCompletedAndExactRetry` checks retained terminal result/original AgentID, one original backend call, no republished historical outcome, rejected duplicate work ID, exact Resume retry and recapture into another incarnation. `TestCheckpointContinuationTerminalAndOriginalLimits` also rejects an explicit terminal continuation. |
| Unresolved work remains blocked until an explicit revision-checked host disposition. | `checkpoint_physical_stage.go` reconstructs canonical historical fences. `checkpoint_disposition.go` compares the complete source/incarnation/work/fence/ownership/operation target before host validation and final commit. `TestCheckpointDispositionRejectsStaleAndIncomplete`, `TestCheckpointDispositionIndependentOutcomesAndRecheck` and `TestCheckpointContinuationPreacceptRejections` distinguish stale or partial dispositions, independent blockers, policy invalidation and rejected continuation with zero new model calls. A disposition records an observation; fresh continuation is a separate host transaction with new content. |
| Incompatible versions, stale bindings, and missing policies fail before model execution. | `checkpoint_preparation.go` reuses the strict reader and known source policy requirements; `checkpoint_reservation.go` reserves the complete prepared caller cohort; `checkpoint_authority_stage.go` requires current implementations before Resume commits. `TestCheckpointPreparationStrictPublicSourceReads` rejects major/minor/profile/features/revisions, `TestCheckpointReservationRejectsCompleteSetAtomically` checks stale/duplicate/busy/leased/unprepared candidates without partial reservation or host validation, and `TestCheckpointAuthorityCurrentImplementationsAndTerminalInterpretation` rejects absent/mismatched policy identities or implementations while the core stays inert. `TestCheckpointPublicInstalledProfiles` exercises public profile and semantic-version rejection. |

## Shared contracts and required scenarios

These are the shared obligations in #44 and the two tool construction orders in
#20. C01–C29 and the financial table below retain more detailed selectors.

| Published obligation/scenario | Integrated evidence and scope |
| --- | --- |
| Existing Message/Wait/Results/OnEvent/Backend API, structured content and admission | C01 and C10; `checkpoint_api_external_test.go` preserves positional Task, comparable AgentStatus and custom Backend fixtures; both downstream scripts compile external consumers. The ordinary task, streaming and content suites remain required. |
| Stable collaboration/work/participant/instance identity; host status authority | C09, C20; `TestCheckpointPhysicalActualH1Lineage`, `TestCheckpointResumeActualMultiAssigneeReportsTimersAndCounts`, `TestCheckpointAuthorityPendingCoordinatorAndSupervisorStayData` and public profile tests retain original identity, individual outcomes and host-pending work after native completion. |
| Both construction orders; no attachment-time tool installation; exclusive borrowed ownership | C05–C07; reservation, Resume, disposition, continuation and public consumers exercise prebound tools and a bridge installed before Start. `TestCheckpointReservationRejectsCompleteSetAtomically` rejects wrong catalogs, handles, aliases and existing leases. Caller-started agents remain caller-owned through close. |
| Coordination outside native slots; finite lifetime; partial/unknown spending; once-only terminal accounting | C07, C10, C13–C15, C27, C29; held-policy and shutdown tests inspect actual native/ledger owners; all 16 original spending tests and recovery bridges below remain required. Imported spending is descriptive and never restores an active financial reservation or adds a charge. |
| Caller input ownership, SDK output closure, submission versus admission, backpressure snapshots | C28–C29; `TestCheckpointRecoveryAbandonedOutputsAndInputOwnership` checks nil/closed/overflow inputs, Err/Done, drained closed outputs, retained blockers, open caller channels and borrowed agents. The ordinary collaboration suite retains admission/outcome semantics. |
| Exact host routing and infrastructure sender identity; peer receipts do not wait for a model | C17–C18; `TestCheckpointAuthorityActualExactDeliveryRecipients` and `TestCheckpointResumePeerDeliveryAndLostEvidence` preserve approved routes and do not replay pending delivery. Original peer/coordinator tests retain sender stamping and receipt behavior. |
| Stable schemas and explicit fresh grants; native turns serialized; replacement aliases preserved | C09, C17, C26; reservation validates prepared catalogs, authority stages current grants and approvals, and continuation uses ordinary FIFO/native admission owners. `TestCheckpointContinuationOriginalFIFOAndFailure` and `TestCheckpointContinuationPipelineFreshInputsAndEpochs` exercise fresh task ordering and exact epochs. |
| Completed/pending/in-flight/replaced round trips and caller-rebound fake agents | C08–C12, C19, C21; actual completed and post-cut-effect Resume tests, `TestCheckpointPhysicalActualH1Lineage`, `TestCheckpointResumePublicReplacementConfiguration` and the public recovery recipe retain historical slots and blocked uncertainty across recapture. |
| Ownership conflicts, retry and crash-after-effect safety | C06, C12, C21–C25; reservation conflict tests, concurrent exact Resume retry, exact disposition retry and `TestCheckpointResumeOldCutAfterRealPostCutEffect` prove that a real post-cut side effect is neither rediscovered nor replayed from the older cut. Callback/wrapped-effect/liveness evidence-loss tests retain independent unresolved fences. |
| Native opt-ins and no implicit restore/replay | C02–C03, C12, C22; preparation and Resume reject `NativeResume: true` with unsupported-feature errors, even if capabilities advertise support. The host must actually exclude all old-runtime activity until recovery closes. Summary handoff stays separate; no cross-provider or native-context restoration is promised. |

The public recipe covers both construction orders and content disabled/enabled
using actual fake-backed tasks and ledger entries. Room, Connection and Pipeline
fixtures use their installed public descriptors. The [boundary validation map](checkpoint-recovery-validation.md)
covers inherited limits, shutdown joins and durability separation. Deterministic
fixtures establish SDK behavior; authenticated live-provider recovery was not run
and native conversation resume remains unsupported.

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
unavailable original R numbering remains an explicit provenance limitation.
The older compiler criterion is superseded by the later published policy;
neither Go1.22 support nor equivalence to private requirements is claimed.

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
The #44 delivery PR records its final review, CI and closure evidence. #20
retains its separate epic audit. Fake tests do not establish native support.
