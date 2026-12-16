# Immutable checkpoint history staging

The internal history stage reads strict D1 documents under caller-owned byte,
record and validation limits. It produces one attempt-local plan containing
immutable descriptive bytes. Snapshot reads return detached copies. The plan
retains original collaboration identity, source lineage, owner record versions,
work/admission identity, assignment epochs, terminal history, reports, status
results, native outcomes and recorded accounting attribution.

Every nonterminal work item is classified as blocked, including admitted work
without a recorded TaskID. Completed, failed and cancelled work is classified as
terminal history. These classifications grant no execution or publication rights.
Known original identities cannot change during staging. The existing D1 history
validator rejects changed terminal identities and immutable reports/results.

Missing reports, native outcomes, accounting and task attribution are recorded
explicitly. A recorded report with omitted ContentOff content remains distinct
from missing report evidence and from an included empty report. Accounting keeps
original RunID, TaskID and AgentID, nil unknown amounts, partial known amounts,
coverage and ledger-persistence observations. No new allowance is inferred.

The stage does not install work into a collaboration, bind agents, reserve
leases, run policy callbacks, publish outputs, write a ledger or provide a
continuation operation. Native physical/accounting fields describe source
observations only. Atomic recovery integration and host reconciliation remain
separate work. Public capture continues to reject incomplete owner coverage;
staging and inert preparation do not report public restore success.
