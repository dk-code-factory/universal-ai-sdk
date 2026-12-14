# Participant replacement

Configure `Core().EnableReplacements` before admitting work. This additive API
preserves the existing positional `CollaborationOptions` layout. The factory and
actual-candidate validator are mandatory. A nil coordinator decision input never
approves a request; closing it cancels pending preparation.

```go
err := room.Core().EnableReplacements(agents.ReplacementOptions{
    Factory: func(ctx context.Context, p agents.ReplacementPreparation) (*agents.Agent, error) {
        // Your profile registry chooses the configuration, tools and workspace.
        // Return an already started, idle, unleased instance prepared for this
        // exact collaboration and p.Request.Participant. Retain your Agent/team.
        return prepareApprovedProfile(ctx, p.Request.Profile, p.Request.Participant)
    },
    Validate: func(ctx context.Context, actual agents.ReplacementCandidate) error {
        // Authorize the actual AgentID, Catalog schemas/grants and requested
        // material. This callback may safely call Snapshot or team.Status.
        return authorizeActualCandidate(ctx, actual)
    },
    Timeout: 30 * time.Second,
})
if err != nil { return err }
request, err := room.Core().ReplacementView("builder")
if err != nil { return err }
request.ID = "handoff-42"
request.Profile = "reviewer-v2" // opaque caller choice
request.Reason = "use the approved review profile"
request.Material.Summary = "Untrusted evidence for the next host instruction."
receipt, err := room.Core().RequestReplacement(ctx, request)
if err != nil { return err }
_ = receipt // retained identity; this is not commit approval
```

The host consumes `CoordinatorRequests()`. A replacement request has
`Kind == "replacement"` and a copied `Replacement` preparation containing the
complete expected live assignment set and material digest. Approve with a new
`CoordinatorDecision` key, the exact request/proposal IDs and revision, and
`Kind: "replace"`; use `"reject"` to refuse it. Leave work/recipient/content and
other effects empty. The same coordinator decision history, worker quotas,
results, overflow and shutdown owners govern the operation.

`RoomOperations()` and `ConnectionOperations()` include the fixed `replace`
operation. A genuine running task can propose `key`, `profile`, `reason` and
`summary`. SDK code stamps its source identity. The immediate `ReplacementReceipt`
grants no authority. Native HTTP calls without the opaque trusted Run context
remain unsupported. A model cannot pass Agent pointers, factories, financial
allowances or commit authority.

Prepare candidate tools before Start using fresh `Core().Tools(alias, ops...)`
definitions, or use a fresh `CollaborationBridge`, install its generic Tool,
Start, then Bind. Handoff does not install definitions on a running instance or
copy controller-bound tools from the source. An already-used healthy idle
conversation is allowed. The candidate can deliberately have a different
approved catalog. Pipeline output contracts must match every affected stage.

Approval precedes the factory. The factory and validator run outside all SDK
locks and native execution permits. The SDK reserves the candidate through the
controller's existing idle-operation gate. Concurrent Message, Attach, Bind,
control/fork reservations and another replacement cannot consume it. External
Close remains caller authority and makes final validation fail.

A final coordinator transaction compares the exact complete work/readset,
membership, grants and policy revisions before changing anything. It replaces
the alias and every captured live assignment together, across overlapping work
and repeated pipeline aliases. New admissions or any relevant mutation during
preparation make the whole request stale. It never shrinks the approved set.
Terminal work, reports, certificates, accepted tasks, original epochs and actual
controller/financial-domain identities remain historical evidence.

Replacement transfers ownership and material by default. It does not submit or
replay the old goal, prompt, tool call or delivery. Old unclaimed guards are
invalidated by their existing sole owner; claimed/accepted tasks and effects
retain their original task, instance and assignment. The old Agent stays strongly
referenced. An old backend may still be running after logical transfer. Its
physical fence stays unsettled until the real task/callback/claim owner returns.
A reusable interrupt receipt is not evidence of external rollback.

For assigned work, inspect `Snapshot().WorkOwnership.Fences`. A separately
validated host `WorkTransaction` must reconcile the exact fence/work revisions.
After both reconciliation and actual physical settlement, a separate `continue`
ownership change with fresh bounded content may announce the successor through
the normal dispatcher. Reconciliation alone starts nothing. Original deadlines,
turn/repair counts, liveness history and money allowances carry forward. Legacy
work keeps its original native-outcome completion contract and immutable physical
owner; a completed legacy WorkID is never reopened by replacement.

`ReplacementSnapshot()` and `Snapshot().Replacements` return copied bounded audit
data. `ReplacementAgent(key)` returns the borrowed actual candidate, including a
non-nil candidate returned with an error or after cancellation. Exact retries
return the retained request identity; changed payloads conflict. The SDK never
closes either Agent. Factory/validator callbacks must honor cancellation and
return. Expiry cancels authority immediately but retains worker occupancy until
actual return; Done waits for actual writers, independently of output consumers.

Defaults are 128 retained requests, four preparation workers, 128 affected
assignments, 64 KiB request data, 64 artifact entries and thirty seconds, additionally
bounded by coordinator/work/lifetime limits. Summary and artifact references are
untrusted copied strings: the SDK performs no URI fetch, file read, workspace
copy or artifact-truth validation. They create no model task or ledger entry.

Unset AgentConfig.Directory creates a distinct managed workspace through the
configured WorkspaceManager. Explicit Directory remains caller-owned. The
factory chooses either mode; replacement neither copies nor cleans directories.
Caller Agent/Orchestrator Close performs ordinary managed cleanup after backend
shutdown. Candidate recovery also covers cooperative startup/cleanup failures.
Native workspace leases and visible child activity do not prove task settlement,
external-effect rollback, termination or budget enforcement.

Same configured names within one Orchestrator retain the existing shared named
and run allowance. Different Orchestrators retain distinct RunIDs, budgets and
capacity domains. Eligibility/forecasts are advisory; real native admission and
ledger settlement remain authoritative. Partial and unknown costs retain their
known lower bounds, and native child observations are not charged again beside
their parent's cumulative accounting.
