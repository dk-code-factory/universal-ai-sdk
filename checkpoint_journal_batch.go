package agents

import (
	"maps"
	"slices"
	"unsafe"
)

// A batch is prepared under the original owner locks after final read-set
// validation. No host callback or wait belongs in this span. Detached staging
// exercises the ordinary bounds, history and protected terminal checks; abort
// publishes neither reservations nor rows. Producers cannot interleave the cut.
type checkpointJournalBatch struct {
	journal    *checkpointJournal
	draft      *checkpointJournal
	terminal   string
	acceptance bool
}

func checkpointBatchCost(rows, records, history, reservations, ids uint64) uint64 {
	return rows*uint64(unsafe.Sizeof(checkpointStateRecord{})) + records*uint64(unsafe.Sizeof(checkpointJournalRecord{})) + history*uint64(2*unsafe.Sizeof(checkpointReference{})+unsafe.Sizeof(checkpointStateRecord{})+128) + reservations*uint64(unsafe.Sizeof(checkpointJournalReservationRecord{})+80) + ids*128
}

type checkpointValidationCredit struct {
	id         string
	acceptance bool
}

func (j *checkpointJournal) beginBatch(protected ...checkpointValidationCredit) (*checkpointJournalBatch, error) {
	j.producerMu.Lock()
	j.mu.Lock()
	// Charge detached container storage before allocating it. Payloads are immutable
	// and shared; map terms estimate per-entry storage, not exact sparse-map heap size.
	cost := checkpointBatchCost(uint64(len(j.rows)), uint64(len(j.snapshot.Records)), uint64(len(j.history)), uint64(len(j.reservations)), uint64(len(j.ids)))
	terminal := ""
	acceptance := false
	if len(protected) > 0 {
		terminal, acceptance = protected[0].id, protected[0].acceptance
	}
	remaining := j.validationAvailable(terminal, acceptance)
	if cost > remaining {
		j.mu.Unlock()
		j.producerMu.Unlock()
		return nil, checkpointFailure(errCheckpointLimit, "journal_batch_bytes", nil)
	}
	draft := &checkpointJournal{decisionBatch: j.decisionBatch, replacementBatch: j.replacementBatch, transientValidation: j.transientValidation + cost, snapshot: j.snapshot, rows: slices.Clone(j.rows), reservations: maps.Clone(j.reservations), ids: maps.Clone(j.ids), history: maps.Clone(j.history), next: j.next, terminalHistory: j.terminalHistory}
	draft.rowBytes = maps.Clone(j.rowBytes)
	draft.snapshot.Records = slices.Clone(j.snapshot.Records)
	return &checkpointJournalBatch{j, draft, terminal, acceptance}, nil
}
func (b *checkpointJournalBatch) abort() {
	if b.journal != nil {
		b.journal.mu.Unlock()
		b.journal.producerMu.Unlock()
		b.journal = nil
	}
}
func (b *checkpointJournalBatch) commit() {
	j, d := b.journal, b.draft
	j.snapshot, j.rows, j.reservations, j.ids, j.history, j.next, j.terminalHistory = d.snapshot, d.rows, d.reservations, d.ids, d.history, d.next, d.terminalHistory
	j.rowBytes = d.rowBytes
	b.abort()
}

// charge bounds additional detached owner containers before callers clone them.
func (b *checkpointJournalBatch) charge(bytes uint64) error {
	j := b.draft
	if bytes > j.validationAvailable(b.terminal, b.acceptance) {
		return checkpointFailure(errCheckpointLimit, "journal_batch_owner_bytes", nil)
	}
	j.transientValidation += bytes
	return nil
}
