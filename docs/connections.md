# Two-agent connections

`collab.NewConnection` borrows exactly two caller-started Agent instances for
persistent assigned work. `collab.RunConnection` adds positive `MaxAdmittedWork`
and `MaxElapsed` bounds. Each work item supplies both participants and their
responsibilities. A dedicated native supervisor is a separate, optional role.

```go
connection, err := collab.NewConnection(ctx, collab.ConnectionOptions{
    Participants: [2]string{"author", "reviewer"},
    Work: workInput,
    Control: controlInput,
    ReviewRevise: &collab.ReviewReviseOptions{
        Author: "author", Reviewer: "reviewer",
    },
    Collaboration: agents.CollaborationOptions{
        Coordinator: &agents.CoordinatorOptions{Decisions: decisions},
        AssignedWork: &agents.AssignedWorkOptions{StatusPolicy: hostStatusPolicy},
    },
})
// Handle err. Install connection.Tools(alias) before starting each Agent.
// Then Attach the caller-owned instances under their configured aliases.
_ = connection
_ = err
```

Alternatively, install `agents.ConnectionOperations()` in a generic
`CollaborationBridge` before startup, then explicitly Bind and Attach each
instance. A recipe requires all five canonical operations and current grants.
Construction may precede preparation and attachment; actual work admission
requires both live members, a coordinator, and a host status policy. The same
restrictions apply through `Core()`. Direct exchange without `ReviewRevise`
uses the ordinary room operations and allows only the exact other participant.
Neither mode selects a speaker or waits inside a tool for the other model.

## Review and revision

The fixed `review_revise` operation returns an immediate proposal receipt:

| Action | Required fields | Meaning |
| --- | --- | --- |
| `artifact` | `key`, `content` | Author's initial artifact; host routing approval is required. |
| `review` | `key`, `content`, `artifact` | Reviewer's evidence for the exact delivered artifact ID. |
| `repair` | `key`, `content`, `request` | Author's real child artifact after the exact host guidance request. |
| `continue_artifact` | `key`, `content`, `artifact` | Fresh author child after explicit W3 ownership continuation of the exact historical artifact. |

The host uses ordinary C3 decisions to approve or reject routing. To request
an author repair from a review, submit `Kind: "request_repair"`, bounded
`Guidance`, and `RepairTarget: &agents.ReviewRepairTarget{ArtifactID: artifactID,
EvidenceID: reviewProposalID}`. Use the current coordinator revision as with
other code decisions. This distinct decision keeps ordinary `revise` behavior
unchanged outside the recipe. C4 structured decisions use the same validator.

Guidance is delivered to the original author through the existing inbox or
native fallback boundary. The returned `PeerDelivery.Repair.RequestID` is the
child's `request`. The SDK records the actual author TaskID, original root,
parent request, exact reviewer evidence and host decision. Original artifacts
and routes remain historical records. Old reviews never acquire authority over
a newer artifact. Exact retries return their original receipt; changed content
or targets under the same key conflict. Ownership changes do not replay work
or retarget old evidence. After a same-alias ownership epoch change, W3 must
settle and reconcile uncertain old work before the host supplies a fresh
continuation instruction. Only that exact current author's genuine new task can
use `continue_artifact`, naming the last historical artifact. Its new proposal
retains the original root/deadline and consumes one cumulative child revision;
the host must approve the new route. Old guidance cannot authorize it.

`MaxRevisions` counts admitted repaired author artifacts. Nil uses three; a
pointer to zero permits initial review with no repair. It cannot widen common
C3/W5 repair limits. The last permitted child can still be reviewed and accepted
by the host. A further required repair produces `ErrReviewReviseExhausted`.
The default `Exhaustion: "cancel"` cancels that work; `"await_policy"` retains
host authority to choose its status under the original finite lifetime.

## Host status and lifetime

Native answers, review text, agreement, routing decisions and Stop do not choose
`WorkCompleted`. The Go `StatusPolicy` receives an independently copied
`AssignedWorkSnapshot.ReviewRevise` with the artifact, review, guidance, lineage
and recorded decisions. It decides semantic status using the exact current
report and evidence revision. Stop cancels unfinished work. Logical terminal
status can precede physical settlement; outcomes and Done wait for actual native
execution, routing, validation, policy and reminder obligations.

Closing work input or reaching the successful admission cap seals intake while
admitted exchange, review, repair and status processing continue. The absolute
run deadline still applies. Work/root clocks, explicit-report liveness, native
attempt caps and the original financial domains are shared with the common
engine. Inbox observation, summaries and recipe metadata create no task or
charge. Every actual fallback, author repair or supervisor task uses the normal
acceptance and ledger owner.

Outputs are the common engine's live read-only channels; there is no hidden
completion reader. Close releases borrowed Agents without closing them. Clean
settled detach/drain preserves native conversations. Destructive cancellation
can retain `ErrConversationLost` and unknown/partial cost evidence. The bundled
native HTTP tool transports reject unauthenticated collaboration origins;
provider metadata alone cannot authorize recipe or report operations. No
portable hook intercepts arbitrary native built-ins or hidden child work.
