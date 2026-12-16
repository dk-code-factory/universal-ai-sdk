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
	journal *checkpointJournal
	draft   *checkpointJournal
}

func (j *checkpointJournal) beginBatch() (*checkpointJournalBatch, error) {
	j.producerMu.Lock()
	j.mu.Lock()
	// Charge detached container storage before allocating it. Payloads are immutable
	// and shared; map terms estimate per-entry storage, not exact sparse-map heap size.
	cost := uint64(len(j.rows))*uint64(unsafe.Sizeof(checkpointStateRecord{})) + uint64(len(j.snapshot.Records))*uint64(unsafe.Sizeof(checkpointJournalRecord{})) + uint64(len(j.history))*uint64(unsafe.Sizeof(checkpointReference{})+unsafe.Sizeof(checkpointStateRecord{})+64) + uint64(len(j.reservations))*uint64(unsafe.Sizeof(checkpointJournalReservationRecord{})+80) + uint64(len(j.ids))*128
	remaining := j.snapshot.Options.MaxValidationBytes - j.snapshot.ValidationUsed - j.snapshot.ValidationReserved - j.transientValidation
	if cost > remaining {
		j.mu.Unlock()
		j.producerMu.Unlock()
		return nil, checkpointFailure(errCheckpointLimit, "journal_batch_bytes", nil)
	}
	draft := &checkpointJournal{transientValidation: j.transientValidation + cost, snapshot: j.snapshot, rows: slices.Clone(j.rows), reservations: maps.Clone(j.reservations), ids: maps.Clone(j.ids), history: maps.Clone(j.history), next: j.next, terminalHistory: j.terminalHistory}
	draft.snapshot.Records = slices.Clone(j.snapshot.Records)
	return &checkpointJournalBatch{j, draft}, nil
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
	b.abort()
}

// charge bounds additional detached owner containers before callers clone them.
func (b *checkpointJournalBatch) charge(bytes uint64) error {
	j := b.draft
	if bytes > j.snapshot.Options.MaxValidationBytes-j.snapshot.ValidationUsed-j.snapshot.ValidationReserved-j.transientValidation {
		return checkpointFailure(errCheckpointLimit, "journal_batch_owner_bytes", nil)
	}
	j.transientValidation += bytes
	return nil
}
