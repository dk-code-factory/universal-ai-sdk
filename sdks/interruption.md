# Graceful interruption

`Agent.Interrupt(ctx)` requests a graceful stop of its current message. For a borrowed agent, use `Collaboration.Interrupt(ctx, workID)` instead: direct Agent control returns `ErrAgentLeased`, and the collaboration method targets only that admitted work item. Neither call closes the Agent or stops collaboration admission. Calls use the earlier of the caller deadline and five seconds. Custom optional backends must honor their context.

Before native work, read cached capabilities and require both supported and available interruption:

```go
snapshot, err := agent.Capabilities()
if err != nil {
    return err
}
interrupt := snapshot.Lookup(agents.FeatureInterrupt)
if interrupt.Support == agents.SupportUnsupported {
    return agents.ErrUnsupportedFeature
}
if interrupt.Support != agents.SupportSupported || interrupt.Availability != agents.AvailabilityAvailable {
    return agents.ErrUnavailable
}
```

Missing optional backend operations and reviewed unsupported mappings return `ErrUnsupportedFeature`. Unknown or unavailable runtime availability returns `ErrUnavailable`. These rejections do not cancel the active message. An idle or already-settled target is unavailable. Competing active interruption requests return `ErrOwnershipConflict`.

With peer routing enabled, `Collaboration.Interrupt(ctx, workID)` still targets the original admitted work's TaskHandle. Approved peer deliveries have separate task identities and continue under their existing routing policy and deadlines. Repeating a control for settled source work returns `ErrUnavailable`; it cannot select a peer turn that shares the WorkID. Pending peer activity continues to retain participant leases. Use collaboration stop to cancel the room's unfinished work and peer deliveries.

A successful native interruption receipt identifies the exact SDK AgentID and TaskID, with infrastructure-stamped collaboration/work/participant correlation where applicable. `InterruptInterrupted` means the target stopped; `InterruptCompleted` means normal completion won the race. `Reusable` becomes true only after correlated provider terminal evidence and the original `Backend.Run` return. Request acknowledgements and `ErrInterrupted` alone never establish reusable settlement. A successor message stays serialized behind the original execution and control barrier. Control waits after Run returns hold no execution permit.

A message that has not entered Backend.Run can be canceled without a native operation. Its receipt has `InterruptQueued`; `Reusable` remains false because queued cancellation makes no claim about native conversation health. Unrelated running work is untouched. A canceled queue item still receives its ordinary single terminal outcome and ledger row.

Wait on the original TaskHandle or collaboration WorkOutcome for terminal publication and accounting. Confirmed interruption returns `ErrInterrupted` on that outcome, with `cancelled` status and available partial output/usage. The control request creates no separate model-spending row. Missing interrupted-turn counters remain unknown. Normal completion winning the race retains its normal result. Host code remains responsible for deciding whether collaboration goals are complete.

After a delivered request, timeout, protocol failure, wrong/missing settlement identity, EOF or other uncertain termination returns `InterruptUncertain` and `ErrConversationLost`, preserving cancellation/deadline causes. The instance rejects subsequent model execution; explicitly start another Agent if recovery is appropriate. No work is replayed. Late receipts cannot undo Agent.Close. `Reusable` is a settlement observation, not a promise against a later caller cancellation, close or transport failure.

Message-context cancellation remains hard cancellation. Collaboration.Close stops admission, cancels unfinished work, publishes terminal snapshots and releases leases; it never closes a borrowed Agent. Agent.Close permanently closes the Agent and its owned process/endpoints. Hard cancellation can leave the native conversation lost even while the borrowed Agent object remains open. To reuse a borrowed conversation, explicitly interrupt while its work is active, wait for its terminal outcome, then detach or close the collaboration. These calls do not roll back tool effects, promise immediate interruption or guarantee that native background children stopped.

| Reviewed adapter | Graceful native interruption |
|---|---|
| Codex 0.172.0 | `turn/interrupt` targets the private thread/turn IDs. Its empty acknowledgement is followed by exact `turn/completed` evidence and original Run completion before reuse. |
| Claude Code 2.1.337 | Unsupported by this shared adapter. Native interrupt receipts precede clean interrupted results and do not establish reusable settlement for the adapter's UUID-less input stream. |
| Antigravity 1.5.28 | Unsupported without a pinned request plus reusable-settlement mapping. A `cancelled` prompt result or generic ACP behavior alone is insufficient. |
| Custom Backend | Optional `BackendInterrupter` plus cached `BackendCapabilities`; existing Backend implementations compile unchanged. |

Codex evidence is pinned in [interruption-contract.json](../contracts/codex/0.172.0/interruption-contract.json). Native identifiers, protocol frames and provider diagnostics remain private. Deterministic protocol fixtures cover settlement and failure paths without authenticated model checks.

OpenCode 2.5.1 supports the same shared interruption API using native `POST /api/session/{id}/interrupt`. Its HTTP acknowledgement alone proves no settlement. The adapter requires the original prompt delivery into execution, a subsequent execution terminal event, native wait settlement and Run completion before reuse. A steer can join an existing busy period without a new start event. Hard cancellation and uncertain settlement make its conversation unusable. See [OpenCode capabilities](opencode.md).
