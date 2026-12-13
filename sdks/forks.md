# Native history forks

`Orchestrator.Fork` branches an explicitly authorized, idle and unleased source into a new caller-owned `Agent`. Supply the source object and its exact `Status().AgentID`. A source from another Orchestrator, stale identity, missing authorization, active work or collaboration lease is rejected before native execution. Detach and wait explicitly before forking a borrowed source. The authorization callback runs outside SDK locks and must honor its context. Authorization and initialization use the caller context with a thirty-second limit and no model execution slot. Failed initialization then performs separate cleanup with a five-second backend deadline and a thirty-second workspace deadline. Cleanup callbacks must honor their contexts; individual filesystem calls depend on the OS and storage. While it runs, competing source submissions, attachment and forks return `ErrAgentBusy`.

```go
child, receipt, err := team.Fork(ctx, source, agents.NativeForkOptions{
    SourceAgentID: source.Status().AgentID,
    Authorize: func(ctx context.Context, request agents.NativeForkAuthorization) (bool, error) {
        return hostAllowsHistoryCopy(request.SourceAgentID, request.AgentID), ctx.Err()
    },
})
if err != nil { /* inspect receipt.State and errors.Is(err, agents.ErrUnavailable) */ }
// On success retain child while using its handles, then call child.Close().
```

The child has a distinct SDK instance, fresh native process and authenticated Go-tool endpoint. It inherits the immutable configured source template and fixed tool definitions; collaboration bindings are installed afresh. With automatic workspace management, the child receives its own workspace, initialized according to the manager's policy rather than copied from the source agent's current files. An explicit configured `Directory` is inherited and remains caller-owned. The child is unleased and is never attached, substituted or granted participant access automatically. Source and child can be closed and used independently; each managed workspace is cleaned with its agent.

`NativeHistory` promises the provider's native persisted conversation-history branch. For Claude, completion confirms native history restoration into the fresh-session child; it does not confirm completed transcript writes or disk durability. It adds no guarantee about in-memory process state, running tools/subagents, undo snapshots, workspaces, credentials or external resources. This differs from an explicit summary/artifact handoff. No model prompt or tool call is replayed, including on unsupported or uncertain requests.

| Binding | Shared support | Native completion evidence |
| --- | --- | --- |
| Codex 0.172.0 | Supported for a live idle source | Native `thread/fork` by private source thread ID returns a distinct idle thread; source parent identity is checked when present. |
| Claude Code 2.1.337 | Supported after a successful source turn establishes history | Native headless `--resume --fork-session --session-id`; successful post-boot `initialize` must report `session_state: idle`. |
| Antigravity 1.5.28 | Unsupported | An advertised `fork` capability alone does not verify the pinned wire operation and ownership/completion contract. |

`ReviewedCapabilities` is static; initialized runtime availability remains separate. Claude availability is unknown before its first successful source result. Lost sources and unverified capability availability fail clearly. Cross-provider requests always return `ErrUnsupportedFeature`. Known unfinished native child activity can also reject a fork as busy; native child observation does not promise exhaustive visibility. Exact reviewed evidence is in each binding's `fork-contract.json`.

`NativeForkReceipt` carries SDK identities, version, capability evidence, ancestry and `created`, `unsupported`, `unavailable`, `rejected` or `uncertain` state. Errors support existing `errors.Is`/`errors.As` categories and wrapped cancellation/deadline matching. Native conversation IDs and provider payloads stay private. Cancellation or failure closes only new child runtime resources. A provider may retain persisted fork history after an uncertain operation; the SDK does not retry, replay, delete native history or claim that cancellation undid side effects.

`DetailedStatus().ForkLineage`, events, results and spending rows retain immutable source/root SDK AgentIDs and ancestry depth. Existing `AgentStatus` remains comparable with its original positional shape. Spending filters accept lineage fields. Historical source ledger rows are unchanged. Subsequent collaboration/work/participant attribution comes from the ordinary host-controlled message/attachment APIs.

A fork submits no model turn and adds no model spending row. Native cumulative counters can include inherited history, while the fork acknowledgement supplies no exact cost baseline. The first cumulative child result therefore has unknown spending; only observed per-model counters establish the child's baseline for later deltas. Missing models are not assumed new in a fork. An absent accounting report retains known model identities as unknown and discards their counters; it cannot establish a delta across the reporting gap. Partial, dropped, reappearing or reset counters remain unknown until consecutive observations establish a valid delta. In particular, source counters are never copied as a proved child baseline or charged again. Existing unknown-cost spending policy can deny subsequent work; applications should account for this limit explicitly.

Custom backends can implement optional `BackendForker`, `BackendCapabilities` and cleanup ownership (`BackendCloser` or `BackendNativeChildrenCloser`). Capability evidence must verify both support and availability for the exact source. `NativeForkRequest` supplies explicit source/child SDK identity, fresh child configuration and caller authorization. Return `ForkCreated` with `NativeHistory` only after native completion; use `ForkUncertain` when delivery/completion is uncertain, honor cancellation, and safely clean partial child initialization. The required `Backend` interface is unchanged.
