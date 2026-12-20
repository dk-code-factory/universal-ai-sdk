# Dollar accounting

`Options.Prices` supplies a `PriceBook` keyed by provider and exact model ID. Prices are USD per million tokens, with
optional category prices. A `"*"` row is an explicit fallback tariff; there are no built-in market prices.

Each task records `estimatedUsd` , `knownEstimatedUsd` , `reportedUsd` , billing mode, disjoint token categories,
applied prices, timestamps, status, and missing-data notes. Missing counters or prices leave estimates unknown.
`chargedUsd` remains unknown. Subscription valuations and native estimates are **not invoices** or allocations of a
subscription fee.

Cumulative usage baselines stay private to the agent. Codex uses full cumulative task deltas rather than last-model-call
usage. Claude retains model-specific and reported native-subagent usage. Antigravity ACP context occupancy is not
billable usage: token estimates stay unknown when no billable counters exist, while cumulative reported USD can yield
deltas.

Every orchestrator gets an in-memory ledger. Use `OpenLedger(path)` for durable JSON lines, owned and closed by your
program. Ledger write failures return alongside the model result while retaining in-memory evidence.
`Ledger().Summary("")` covers all rows; `Summary("builder")` filters by name;
`SummaryFor(SpendingFilter{RunID: team.RunID()})` isolates one workflow run. One process must own a ledger file; active
work is not crash-recoverable.

## Spending admission

Set `Options.SpendingLimits` to limit admission within the current `team.RunID()` . A run limit covers every configured
name; an entry in `Agents` covers all independent instances of that name, including replacement conversations. When both
apply, each task must fit both allowances. Limits are copied by `New` ; omitted scopes remain unlimited.

Use `SpendingLimits.Run` and `SpendingLimits.Agents` in `Options.SpendingLimits` . Each scope requires an explicit
`Valuation` , `UnknownCost` policy and positive `ReservationUSD` . The reservation is your fixed forecast **per task in
that scope**, in USD of the selected valuation. It is not a prediction made by the SDK. Choose it for your workload,
including possible images, tools and native subagents; byte counts do not predict their cost. `EstimatedValuation`
settles against the complete configured tariff estimate; `ReportedValuation` uses the native reported USD delta
independently of token tariffs. No market prices are fetched. Limits can be zero to deny all new work; reservations must
remain positive. Amounts round to 1e-12 USD, with decimal arithmetic for admission and settlement.

At execution admission, the SDK atomically reserves all applicable financial scopes and global/provider execution
capacity. Accepted work that cannot fit its forecast is denied immediately, including when active reservations
temporarily consume the allowance. It does not wait for those reservations to settle or automatically retry later.
`errors.Is(err, agents.ErrBudgetExhausted)` identifies this outcome. Every accepted denial follows normal result and
accounting completion. It uses ledger status `budget_denied` and event `task.budget_denied` unless cancellation arrives
before terminal status selection. In that case cancellation takes precedence: the status/event are `cancelled`
/`task.cancelled`, and the returned error preserves the budget-denial category. Rejected queue/content submissions still
have no row. A limited task for which `Backend.Run` was never invoked has known zero estimated/reported value and the
note `model_work_not_started` ; it does not introduce unknown incurred spending. With limits unset, existing accounting
and admission behavior is preserved.

Actual available valuation replaces the reservation before execution permits are released, even if the backend failed,
output-schema validation failed, or the message was canceled. Slow or failed ledger writes cannot restore that
allowance. When a valuation is incomplete, `DenyUnknownCost` preserves its known partial value and denies further
admission with `ErrBudgetUnknownCost` . `ReserveUnknownCost` preserves the partial value and retains enough allowance
that their sum is at least the original reservation. A partial value exceeding the reservation is retained in full. In
both policies the settled total remains unknown; partial values and missing tariffs/counters never become a complete
zero. Known actual costs can exceed forecasts and limits, exhausting later admission.

`team.SpendingEligibility("builder")` returns an owned advisory snapshot without starting a backend or reserving money.
It includes the run/name scopes, a reason for denial, `SpentUSD` (nil for unknown), `KnownSpentUSD` , active
`ReservedUSD` , uncertain `RetainedUSD` , `UnknownTasks` and the remaining `AvailableUSD` for admission. `AvailableUSD`
is an allowance calculation, not a claim about remaining actual spending. A snapshot can become stale; actual admission
always rechecks atomically. Extremely large aggregates that cannot fit `float64` set `AmountsOverflow` , saturate
exposed lower bounds and leave `SpentUSD` nil. Internal admission arithmetic does not overflow.

These are valuation-based admission limits, **not strict charge caps**. Delayed/incomplete counters, actual costs above
forecasts, concurrent in-flight work, native tools/subagents and subscription valuations limit accuracy. The policy does
not stop already-running work when a budget is crossed. Message cancellation/`Close` retain available partial accounting
and existing conversation-loss semantics; work is never replayed automatically. Canceling an interactive question alone
does not end the model turn or release its reservation.

Policy state belongs to one orchestrator run, independently of ledger publication. Reusing/reopening a ledger retains
completed accounting but starts a new allowance with a new `RunID` ; historical rows and external `Ledger.Record` calls
do not alter admission. Keep the ledger open until accepted work finishes. There is no recovery of active reservations
after a crash. Existing cumulative SDK-turn deltas own reported parent/native-child usage once; recording a child total
again would duplicate it. Visibility does not provide child-specific admission enforcement. Collaboration participant
aliases, dedicated supervisor attribution and correlated parent/child recovery depend on
[#21](https://github.com/dk-code-factory/universal-ai-sdk/issues/21) ; this API supplies base eligibility and
configured-name limits without inventing that lifecycle.
