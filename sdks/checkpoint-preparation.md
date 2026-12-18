# Inert checkpoint preparation

`CheckpointPreparation` is a caller-owned, single-source preparation owner. Its
zero value is usable. `Prepare` validates the whole source history and request
before allocating an empty paused collaboration. Reading or preparing a source
does not restore work, install policies, attach agents or authorize execution.

```go
var preparation agents.CheckpointPreparation
core, receipt, err := preparation.Prepare(ctx, agents.CheckpointPreparationRequest{
    ID:      "host-recovery-request",
    Source:  source,        // From ReadCheckpoint or a store snapshot.
    Receipt: confirmation, // An exact confirmed store receipt.
})
if err != nil {
    return err
}
defer core.Close()
_ = receipt.Source().Header() // Original descriptive identity and lineage.
```

The caller closes the core. The first successful preparation context governs its
lifetime. Ordinary attachment remains closed while it is paused; tool preparation
and shutdown remain available. Source collaboration IDs are descriptive and do
not replace the new empty core's identity.

Confirmed source is the default. `AllowUnconfirmed` explicitly accepts the exact
visible source when a confirmed receipt is unavailable. A supplied receipt must
still match all source header fields and its artifact digest. The returned
preparation receipt remains unconfirmed if the store confirms that source later.

Exact retries on the same owner return the same core and receipt. Request order
for bindings and policy descriptions is normalized; source, durability mode,
identities and normalized limits are retained in `RequestDigest`. A changed
request conflicts, and closing the core cannot reset that owner. Separate owners
have independent lifetimes; preparation IDs are not a global deduplication key.

`CheckpointBinding` describes proposed agents without reserving them or checking
readiness. The initial binding list can be empty: prepare the core, construct its
tools, start caller-owned agents, then supply the complete candidates through a
separate recovery reservation operation. Adding bindings to a Prepare retry would
change its immutable request. Policy identifiers describe required semantics without installing host
callbacks or authorizing historical state. Rebound reservation and current host
authority require separate recovery stages.

Zero preparation limits select 32 bindings, 64 KiB of request metadata and the
finite `CheckpointReadLimits` defaults. Binding limits cannot exceed 1024;
request metadata limits cannot exceed 16 MiB. Source/content limits are enforced
again even for a checkpoint originally read under larger limits.

`NativeResume` defaults off. Explicit requests return `ErrUnsupportedFeature`;
capability advertisements and native fork support cannot enable this operation.
Preparation makes no native or model calls and provides no activation method.

New captures require `recovery_time_v1`, retaining original wall-clock capture
and room lifetime evidence. Older artifacts remain readable and preparable;
they cannot certify elapsed recovery time. Lifetime staging rejects backward
clocks and overflow, preserves absolute work/root cutoffs, count reservations,
journal validation/terminal credit, and original run/configured-name spending.
Explicit current bounds can narrow original ceilings. Logical timer retirement
retains physical ping uncertainty and creates no timers or new reservations.
Staging remains inert; atomic activation and fresh continuation are separate.

Authority staging additionally requires a validated, held complete candidate
reservation and current Go implementations with explicit semantic identities.
Unknown identities, missing implementations, incompatible installed recipes and
conflicting coordinator consumers fail before activation. Terminal history also
requires supported interpretation. Built-in declarations come from the common
room, connection, review and compiled pipeline owners; omitted schemas are never
installed as empty schemas. Plans retain original observations as host-only data.
Old grants and self-update permits are marked for revocation. Unclaimed deliveries
are superseded; claimed or dispatching deliveries remain unresolved with their
exact original recipients. Fresh operation descriptors use reserved catalogs and
current scopes; a scoped operation still requires a new work-scoped access grant.
Audience projections require a current C5 policy, apply its visibility and preserve
explicit omissions. Sources with C5 enabled require a current replacement policy.
Neither profile text, model labels nor an omitted retry digest grants authority.
