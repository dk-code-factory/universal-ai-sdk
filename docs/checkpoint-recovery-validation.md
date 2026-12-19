# Recovery boundary validation

Issue #122 combines the recovery owners delivered for #44. These deterministic
offline tests use actual SDK tasks, fake backends and explicit host authority.
Authenticated provider validation is separate and requires opt-in.

## Bounds

Zero selects documented defaults. Unsigned byte/count bounds cannot represent
negative values; signed preparation, candidate and output capacities reject them.
After inherited narrowing, recovery bounds each output channel to 1<<20 entries,
including optional owners absent from the source. Larger capacities return
`ErrCheckpointLimit` before allocating a core.
`TestCheckpointRecoveryBoundNormalization` checks zero, maximum minus one,
maximum, maximum plus one and uint64 overflow for every journal bound and each
category's content byte/field/depth bounds. Runtime acceptance checks complement
those configuration checks:

| Boundary | Below / equal / above and retained result |
| --- | --- |
| Journal entries, bytes, history, physical | `TestCheckpointRecoveryReservationCapacityBoundaries` checks atomic reservation/refund; `TestCheckpointCapacityEveryBoundPreservesAcceptedCompletion` exhausts other owners' space while an actual older task returns. |
| Reservations, validation and per-record history | `TestCheckpointJournalTerminalCapacityAndAcceptedUsage`, `TestCheckpointJournalProtectsAllTerminalRowHistory`, `TestCheckpointCapacityEveryBoundPreservesAcceptedCompletion`; accepted native/count return credit remains protected. |
| Record bytes and copied storage | `TestCheckpointCapacityRecordBytesRejectsThenRecovers`, `TestCheckpointRecordCopyExactBudgetAndCausalWireFields`, `TestCheckpointFormatCountLimitsAtBoundaries`; an oversized new admission cannot consume an older receipt. |
| Disposition effects, nested operations, aggregate text | `TestCheckpointRecoveryDispositionAndContentExactBounds`; `TestCheckpointDispositionBoundsBeforeValidation` checks rejection before host policy/history admission. |
| Preparation request bytes | `TestCheckpointRecoveryPreparationExactMetadataBounds` checks exact encoded size, zero/default, negative and integer overflow; failure returns no allocated core or success receipt. |
| Candidate cohort | `TestCheckpointRecoveryBoundNormalization` checks three started candidates against two/three/four slots, default, negative and overflow; failures leave every gate unreserved. `TestCheckpointReservationRejectsCompleteSetAtomically` checks timeout and invalid bindings. |
| Content bytes / fields / depth | `TestCheckpointRecoveryDispositionAndContentExactBounds`, `TestCheckpointScalarOptedContentBounds`, `TestCheckpointJSONExactLexicalBoundaries`; opted-in payloads have independent finite limits. |
| Callback admission and return | `TestCheckpointRecoveryReservationCapacityBoundaries` checks five/six/seven reservation slots with an actual host tool call; `TestCheckpointCallbackAdmissionProtectsReturnBytes` protects delayed returns. |
| Imported history | `TestCheckpointHistoryStrictReaderAndBounds`, `TestCheckpointPhysicalBoundsAndDetachedCopies`, `TestCheckpointLifetimeStageClockAndJournalFailures`; rejection exposes no partial plan. |
| Recovery outputs | `TestCheckpointRecoveryOutputAllocationUsesOriginalCeilings` checks zero/default, negative, below/equal/above original capacities and MaxInt before allocation. `TestCheckpointRecoveryAbandonedOutputsAndInputOwnership` retains blocked history after abandoned output overflow. |
| Original lifetime limits | `TestCheckpointCapacityDefaultActual500`, `TestCheckpointContinuationTerminalAndOriginalLimits`, `TestCheckpointContinuationLivenessHistory`, `TestCheckpointLifetimeStageCountsAndAbsoluteBoundaries`; accepted turns, reservations, deadlines and ping/escalation counts remain original. |

Manual-clock tests acknowledge the original owners' transitions before advancing
time. The actual-500 test runs separately from the root race suite in CI.

## Shutdown and explicit durability

`TestCheckpointRecoveryCloseJoinsActualNativeAndLedger` cancels a fresh recovered
task while its real backend or ledger writer is held, then releases each barrier.
Concurrent Close calls join that writer; historical unknown fences survive Done.
The test covers external Agent close, partial money, actual failed disk append,
run filtering and reopening the ledger. Failed persistence retains an in-memory
row while reload lacks that row. Caller-owned Agents remain usable after ordinary
collaboration close. Barrier cleanups run before fixture Close on assertion failure.

`TestCheckpointRecoveryLatePolicyRetainsBorrowedOwner` holds an actual disposition
or continuation validator across cancellation. Reservation cleanup uses a weak
reference, and callers drop their Agent handle before GC. Close joins the return and no
native execution slot is acquired. `TestCheckpointRecoveryAbandonedOutputsAndInputOwnership`
covers nil/closed inputs and full outputs without closing caller channels.
Existing reservation/import cancellation tests check final read sets and exclusion
release; callback, supervisor and liveness suites retain their own physical joins.

`TestCheckpointRecoveryLaterDurabilityIsExplicit` stores a blocked cut, applies
dispositions and fresh work, and explicitly publishes a later cut. It covers
success, failure before publication, uncertain directory synchronization and lost
receipt/reopen. Restoring the earlier cut retains its original blockers; restoring
the later cut retains the fresh partial failure. Visible bytes require explicit
unconfirmed preparation or the exact separate durability receipt. Reopening and
confirming a store does not promote an earlier preparation's durability label.
Checkpoint durability never repairs or confirms ledger persistence.

Legacy slot descriptors can precede native acceptance. Import restores a missing
TaskID only from unambiguous accepted native evidence for the exact original
work, participant, AgentID, assignment and epoch. Routed children, pings and
supervisor turns are excluded; competing identities remain descriptive in Source.
`TestCheckpointRecoveryLegacyTaskEvidenceRequiresExactUniqueSlot` checks those
attribution boundaries without creating a ledger row or execution owner.

## Financial families

The complete original `TestSpending*` families remain required in the root race
suite. Recovery uses their existing controller, valuation, admission and ledger
owners. The following bridges exercise those owners through D1/D2:

| Original financial families | Recovery coverage |
| --- | --- |
| Concurrent run/name reservations; joint rollback/stable name | `TestCheckpointContinuationActualParentChildFinancialDomain`, `TestCheckpointLifetimeStageOriginalAndSeparateFinancialDomains`: actual parent 7 + child 3, same-name separate runs, no reconstructed 500-dollar allowance. |
| Settlement before released permits/slow record; callback eligibility/slow publication | `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`, `TestCheckpointCallbackHeldCancellationAndReentry`; physical native, money and publication owners remain separate. |
| Unknown policies/partial values; estimated versus reported values | `TestCheckpointLifetimeStageSelectedMoneyIsReadOnly`, `TestCheckpointRecoveryFreshFinancialValuations`: both valuations and unknown policies, actual known/partial/nil costs and retained reservations. |
| Cancellation before/after model; admission/cancel/Close/grant race | `TestCheckpointNativeQueuedCancellationAccounting`, `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`, `TestCheckpointResumeFinalCancellationClosureAndReadset`, `TestCheckpointContinuationPolicyRaceHasNoNativePermit`. |
| Backend/schema failures | `TestCheckpointRecoveryFreshFinancialValuations`: incurred accounting survives both failures and later capture. |
| Persistence failure/run filtering | `TestCheckpointRecoveryCloseJoinsActualNativeAndLedger`: actual failed file append, memory evidence, distinct run filters and disk reload. |
| Boundary precision/overshoot/configuration; large sums | Original `TestSpendingBoundaryPrecisionOvershootAndConfiguration` and `TestSpendingLargeActualSumsCannotOverflowAdmission` retain exact owner arithmetic; `TestCheckpointRecoveryFreshFinancialValuations` exercises recovered overshoot without resetting allowance. |
| Content rejection/queue/accepted denial | `TestCheckpointContinuationActualParentChildFinancialDomain`, `TestCheckpointContinuationTerminalAndOriginalLimits`: accepted denial retains one row, preaccept rejection creates none. |
| Cumulative ownership/no-call baseline; reported cumulative reset | Original cumulative spending tests retain native-conversation baseline ownership; `TestCheckpointPhysicalIndependentObservationStreams`, `TestCheckpointResumeOldCutAfterRealPostCutEffect` keep imported money descriptive and prohibit native replay. |
| No limits/unknown accounting/pure query | `TestCheckpointHistoryContentOffEmptyAndMoney`, `TestCheckpointContinuationExplicitFreshOnce`, `TestCheckpointRecoveryLaterDurabilityIsExplicit`; unknown totals never become zero or new charges. |

The [parent #44 conformance map](checkpoint-recovery-conformance.md) records the
published acceptance audit and merged deliveries. The [public recovery recipes](checkpoint-recovery-recipes.md)
were delivered by #123; #20 retains its separate epic audit.
