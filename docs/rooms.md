# Agent rooms

Import `github.com/dkropachev/universal-ai-sdk/collab`. A `Room` owns one common
`agents.Collaboration` with an immutable admission profile. It borrows your
already started Agents and never closes them. `Core()` exposes the same handle
for coordinator, visibility, spending, dependency, claim and reassignment APIs;
its room profile still applies.

`collab.Work` is an alias of `agents.AssignedWork`. Provide a goal, stable work ID
(or let admission generate one) and explicit assignments/responsibilities.
`collab.Admission` aliases `AssignedWorkAdmission`; submitting on Work is not
acceptance. `collab.Outcome` aliases `AssignedWorkOutcome`, whose `Work.WorkID`,
reports, individual native outcomes, host status and settlement describe that
accepted item. Legacy `agents.Work` retains its existing native completion
behavior and cannot be configured on a room profile.

## Construction and tools

Create the Room before attaching its required participants. Configure the common
options through `RoomOptions.Collaboration`: `Coordinator`, `AssignedWork` host
`StatusPolicy`/proposal input, `Participants` visibility, `Delivery`, `WorkLiveness`,
`WorkOwnership` and `Limits`. The pattern has one public Work input and Control
input. Nested Work/Control/AssignedWork.Work or Room fields are rejected to prevent
multiple owners of those slots. Missing immutable coordinator/status policy is
constructible but remains unready.

Use either preparation order:

1. Call `room.Tools(alias)` (the standard five operations), install the tools in
   AgentConfig before Start, and then Attach the resulting Agent.
2. Create `agents.NewCollaborationBridge(agents.RoomOperations()...)`, install its
   Tool before Start, construct the Room, call `room.Bind(bridge, alias, agent)`,
   and then Attach. Binding does not attach or install new tools.

The default fixed catalog contains `peer`, `coordinate`, `participant`, `work` and
`replace`. Replacement proposals require the host to enable replacements and
approve each request. An empty required Operations list requires the original four
operations (`peer`, `coordinate`, `participant` and `work`). Explicit lists may select the needed
standard operations; assignments always require `work`. An optional extra host
operation can be prepared in the same catalog and remains governed by grants and
actual callback settlement. A forged same-name implementation is not a standard
operation. Grants and binding never change advertised schemas.

Readiness is checked in the actual admission transaction against all required
aliases, current exact instances/leases, prepared canonical operations and grants,
C3 ports or a registered dedicated C4 supervisor, and W1 host status policy.
Initial Groups reference declared required aliases and can exist before attachment;
approved later group changes use the common group owner/revision. A selected
subset cannot bypass another missing required member. `Snapshot().Room` copies
structural readiness and safe missing requirements, effective run bounds, accepted
count, original deadline and stop reason. It cannot prove a channel receiver is
running. Silent configured code ports time out through C3 without approval.

The host snapshot is privileged. Model and supervisor views continue to use common
C5 visibility and grants. Do not serialize a full host snapshot into model prompts.
Bundled native HTTP tool calls still lack verified work-origin authority and return
`ErrCollaborationOrigin`; room construction does not change that provider limit.
Trusted Go backends may invoke prepared tools using their actual Run context.
Use [cached collaboration preflight](collaboration-preflight.md) before setup to
distinguish ordinary tools, host coordination and privileged model invocation.
The same guide describes a complete host-mediated native-text flow.

## Persistent and bounded lifetimes

`NewRoom(ctx, options)` returns a persistent Room immediately. Work history and
queues remain finite (including common MaxWork/MaxPending); persistent does not
mean unbounded storage. Fair delivery and W5 finite default limits are enabled if
omitted. Explicit options retain their common validation, bounds and clock domain.
Coordination holds no native permit; each instance still serializes native turns.

`RunRoom(ctx, RunRoomOptions{RoomOptions: options, MaxAdmittedWork: n,
MaxElapsed: duration})` returns that same live-output Room immediately and requires
both bounds to be positive. The count cannot exceed retained MaxWork. Rejected
proposals do not count. At the committed cap the common loop seals intake before
another receive: extra buffered proposals remain unread and caller-owned. Count
sealing and closing Work allow accepted routing, state/repair/grant proposals and
status policy to progress. They do not cancel work or declare success.

MaxElapsed is the original absolute deadline in the common real or SDK manual
clock domain. It remains armed after count/input seal, including while waiting
for host status or physical callbacks. It narrows original work/route deadlines;
updates, repairs and admissions cannot renew it. Expiry requests cancellation,
records `max_elapsed`, and preserves `context.DeadlineExceeded`; it is not success.
Nil or rejected-only bounded input therefore terminates. Nil persistent Work is
idle. Closing Control disables controls only. The SDK never closes caller inputs.

Only host Go status policy determines semantic completion. Native answers,
participant/supervisor completion proposals and StopDiscussion do not finalize
work. An outcome and Done require host terminal status **and actual settlement**
of accepted native tasks, peer routes, policy/host callbacks, supervisor turns,
W3 effects/fences and W4 obligations. A policy that never approves remains pending
until an original deadline or explicit cancellation. Callbacks/backends must honor
cancellation and return; Go cannot forcibly terminate arbitrary callbacks.

`Control{CancelWorkID: id}` targets precisely that accepted item, including after
its original native answer. `Stop()` requests common cancellation without waiting.
`Close()` requests it and waits for settlement/output closure; repeated calls are
safe. Neither calls borrowed Agent.Close. Use Done with a local context to bound
your own wait. Detach rejects unfinished work before mutation. Clean idle/settled
detach and clean drain preserve native reuse for the three offline provider
contracts. Active hard native cancellation or overflow can lose an uncertain
conversation: retain typed loss/capability evidence and do not replay it. Optional
verified graceful interruption remains an explicit common assignment/epoch API.

## Outputs and recovery

Admissions/Outcomes/Events/Done are the original core channels, with no hidden
reader or collector. Drain them while work runs or choose capacities sufficient
for retained traffic. Full outputs fail clearly, stop intake and cancel work;
Snapshot retains terminal recovery even if a receipt/event could not be emitted.
All SDK outputs close once after actual settlement, without waiting for readers.

The common financial owner records actual accepted tasks once, retaining partial
and unknown values. Room outcomes, supervisor observations and native child
observations add no ledger charge. Spending/count limits are not invoice caps or
proof of enforcement over unobservable native children. W3 dependencies/claims and
explicit H1 replacement extensions act on Core; Room adds no parallel work model,
automatic replacement, fork, resume or replay.
