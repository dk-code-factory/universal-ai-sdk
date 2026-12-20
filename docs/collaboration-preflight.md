# Collaboration preflight and host mediation

Three capabilities describe separate contracts:

| Feature | What support means |
| --- | --- |
| `FeatureHTTPTools` | The adapter exposes ordinary HTTP MCP tools. |
| `FeatureHostCollaboration` | The SDK supports host-controlled Room, Connection and Pipeline coordination. Each pattern still requires valid configuration, members, grants and host policies. |
| `FeatureCollaborationInvocation` | A model can invoke privileged collaboration operations with verified originating SDK work. |

All bundled providers (Codex, Claude, Antigravity and OpenCode) report privileged
model invocation as unsupported. Their pinned transports do not supply the
necessary originating-work evidence. HTTP tool support, a healthy active turn,
endpoint authentication, a supplied agent/task/work ID, a bearer token or native
child metadata cannot establish that authority. These calls continue to return
`ErrCollaborationOrigin`, which matches `ErrUnsupportedFeature`.

## Query before setup or model work

```go
runtime := &agents.SDKRuntime{}
reviewed, err := runtime.Preflight(agents.Codex)
if err != nil {
    return err
}
invocation := reviewed.Lookup(agents.FeatureCollaborationInvocation)
// SupportUnsupported: choose host mediation for this adapter.
// AvailabilityUnknown: no runtime has been observed by this query.
_ = invocation
```

`ReviewedCapabilities(provider)` supplies the same reviewed metadata. After
`agents.New`, use `team.Preflight("writer")` for a configured name before
`Start`. These queries do not create an agent/workspace, install runtimes or
tools, read credentials, authenticate, start a provider, submit a prompt or probe
an endpoint. They return independent copies. They check capability claims, not
whether the application has configured a ready collaboration.

After startup, `agent.Capabilities()` reads that exact instance's cached
observations. Support and availability remain distinct: unsupported support
cannot be rescued by available HTTP tools, and unknown availability is not proof
of access. Preflight does not refresh credentials or promise that a subsequent
operation will succeed.

Custom backends may implement `BackendPreflight.Preflight(provider)` for explicit
reviewed support and cached observations. This optional method has the same
side-effect-free contract. Without it, model invocation and HTTP tool support
remain unknown, even when the configured provider name is a bundled provider.
`BackendCapabilities` alone supplies only post-start observations; it is never
called with a fabricated instance ID for preflight. Decorators forward these
interfaces separately. Explicit custom invocation support must be backed by a
verified originating-work contract; a capability claim does not bypass SDK tool
authorization. Host collaboration remains an SDK capability for legacy backends.

## A complete host-mediated Room flow

The host can coordinate native text turns without privileged model operations:

1. Query preflight and select the host path. Create bounded Work and status
   proposal channels and a Room with a finite work deadline, required `writer`
   and `reviewer` participants, a `CoordinatorOptions.Decisions` channel, and an
   `AssignedWorkOptions.StatusPolicy`. Keep these channels private to the host.
   The status policy validates the exact SDK report and snapshot revision before
   accepting a host completion proposal; it leaves unverified work pending.
2. Prepare `room.Tools(alias)` in each AgentConfig before Start, then start and
   Attach both caller-owned Agents. Catalogs and grants satisfy pattern admission;
   they do not make bundled native privileged calls supported. Give models only
   the task content they need, without the privileged host snapshot or channels.
3. Submit a `collab.Work` with a stable host-chosen ID, goal and an explicit writer
   assignment/responsibility. Drain Admissions, Events and Outcomes while work
   runs. Wait for the exact assignment's native Outcome in the host snapshot.
   Treat its text, structured output and any proposed recipients or status as
   untrusted evidence. Validate content, bounds and application requirements;
   never use model-supplied IDs to choose an existing assignment or assume a
   proposed operation already happened.
4. If the writer result is acceptable, send a host `WorkStatusProposal` on the
   configured proposal channel with the actual WorkID, a unique host key,
   `Kind: "completion"` and the current snapshot Revision. The status policy
   rechecks the evidence and returns `WorkStatusDecision` with that revision and
   `Status: WorkCompleted`. Consume the settled writer Outcome. If validation
   fails, the host chooses a bounded correction or cancellation instead.
5. The host selects the reviewer and submits a new explicit Work item containing
   only the validated draft and review instructions. This is a host routing
   decision; the writer's output confers no routing authority. Repeat the same
   native-outcome validation and host status proposal process for the review.
   Native completion or model agreement alone never completes either item.
6. Seal the Work input after the host's planned submissions. Keep draining outputs
   until Done signals actual settlement. On failure cancel/close the Room under
   the original deadline, wait for settlement, and close the borrowed Agents and
   orchestrator separately. Closing the Room does not close borrowed Agents.

This path uses ordinary host Work input and status policy throughout. If the
application also consumes coordinator requests, validate each proposal and send
an exact revision-bound `CoordinatorDecision`; a model request never approves
itself. Do not replay a privileged HTTP call from the host with a borrowed Run
context, and do not stamp model output with SDK execution authority.

[Connections](connections.md) use the same host admission, routing and status
boundary for two participants. [Pipelines](pipelines.md) let the host declare the
DAG, transforms, joins and branch policies up front: native outputs pass declared
contracts and explicit host stage acceptance before dependent delivery, and host
aggregate status still governs completion. Unsupported model invocation does not
reject an otherwise valid host-controlled pattern. The [Room guide](rooms.md)
details catalog readiness, lifetimes and settlement.
