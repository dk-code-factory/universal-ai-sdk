package agents

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func journalFixture(t *testing.T, edit func(*checkpointJournalOptions)) *checkpointJournal {
	t.Helper()
	o := checkpointJournalOptions{MaxEntries: 32, MaxBytes: 64 << 10, MaxHistory: 64, MaxPhysical: 16, MaxReservations: 8, MaxRecordBytes: 8 << 10, MaxRecordHistory: 16, MaxValidationBytes: 1 << 20}
	if edit != nil {
		edit(&o)
	}
	j, err := newCheckpointJournal("origin-a", o)
	if err != nil {
		t.Fatal(err)
	}
	return j
}
func journalReserve(t *testing.T, j *checkpointJournal, accept bool) string {
	t.Helper()
	return journalReserveBudgets(t, j, "work", checkpointJournalBudget{8, 16000, 16, 4}, checkpointJournalBudget{1, 8192, 4, 2}, accept)
}
func journalReserveBudgets(t *testing.T, j *checkpointJournal, kind string, normal, terminal checkpointJournalBudget, accept bool) string {
	t.Helper()
	id, err := j.reserve(kind, normal, terminal)
	if err != nil {
		t.Fatal(err)
	}
	if accept {
		if err := j.accept(id); err != nil {
			t.Fatal(err)
		}
	}
	return id
}
func journalRecord(j *checkpointJournal, id string, changes ...checkpointJournalChange) checkpointJournalRecord {
	j.mu.Lock()
	position := j.snapshot.Position
	j.mu.Unlock()
	return checkpointJournalRecord{ID: id, TransactionID: "transaction-" + id, Owner: "work", Kind: "observation", Mutation: "logical", Disposition: "applied", Before: position, Changes: changes, Error: checkpointSafeError{Category: "none"}}
}
func journalStage(t *testing.T, j *checkpointJournal, id string, record checkpointJournalRecord) *checkpointJournalStage {
	t.Helper()
	stage, err := j.stage(id, record)
	if err != nil {
		t.Fatal(err)
	}
	return stage
}
func journalAppend(t *testing.T, j *checkpointJournal, id string, record checkpointJournalRecord) {
	t.Helper()
	if err := j.append(journalStage(t, j, id, record)); err != nil {
		t.Fatal(err)
	}
}
func journalRead(t *testing.T, j *checkpointJournal) (checkpointJournalSnapshot, []checkpointStateRecord) {
	t.Helper()
	s, rows, err := j.read()
	if err != nil {
		t.Fatal(err)
	}
	return s, rows
}

func TestCheckpointJournalRejectedReservationsRefund(t *testing.T) {
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxReservations = 1 })
	for i := 0; i < 100; i++ {
		id := journalReserve(t, j, false)
		if err := j.cancel(id); err != nil {
			t.Fatal(err)
		}
	}
	s, _ := journalRead(t, j)
	if s.Used != (checkpointJournalBudget{}) || s.Reserved != (checkpointJournalBudget{}) || s.ValidationUsed != 0 || s.ValidationReserved != 0 || len(s.Reservations) != 0 {
		t.Fatal("provisional rejection retained capacity", s)
	}
	id := journalReserve(t, j, true)
	if err := j.cancel(id); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("accepted terminal capacity was released", err)
	}
	if _, err := j.reserve("work", checkpointJournalBudget{1, 1000, 1, 1}, checkpointJournalBudget{1, 1000, 1, 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("reservation bound", err)
	}
}

func TestCheckpointJournalTerminalCapacityAndAcceptedUsage(t *testing.T) {
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxEntries = 2 })
	id := journalReserveBudgets(t, j, "work", checkpointJournalBudget{1, 8192, 1, 1}, checkpointJournalBudget{1, 8192, 1, 1}, false)
	r := journalRecord(j, "admit")
	r.Mutation = "audit"
	stage := journalStage(t, j, id, r)
	if err := j.append(stage); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("unaccepted append", err)
	}
	if err := j.accept(id); err != nil {
		t.Fatal(err)
	}
	if err := j.append(stage); err != nil {
		t.Fatal(err)
	}
	s, _ := journalRead(t, j)
	if s.Used.Entries != 1 || s.Reserved.Entries != 1 || s.ValidationReserved == 0 {
		t.Fatal("accepted usage or terminal reservation", s)
	}
	r = journalRecord(j, "extra")
	r.Mutation = "audit"
	if _, err := j.stage(id, r); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("normal append consumed terminal capacity", err)
	}
	r.ID, r.TransactionID, r.Terminal = "finish", "transaction-finish", true
	journalAppend(t, j, id, r)
	s, _ = journalRead(t, j)
	if s.Used.Entries != 2 || s.Reserved != (checkpointJournalBudget{}) || s.ValidationReserved != 0 || s.Reservations[0].Consumed != s.Used {
		t.Fatal("terminal accounting", s)
	}
	if err := j.accept(id); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("finished action reopened", err)
	}
}

func TestCheckpointJournalAtomicCutsStaleStagesAndCopies(t *testing.T) {
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	p, m := checkpointFixture("participant"), checkpointFixture("metadata")
	p.ID, m.ID = "participant-a", "metadata-a"
	r := journalRecord(j, "introduce", checkpointJournalChange{After: &p}, checkpointJournalChange{After: &m})
	stage := journalStage(t, j, id, r)
	stale := journalStage(t, j, id, r)
	// Mutation of caller data after staging cannot alter the accepted cut.
	p.Participant.Participant, m.Metadata.Participant = "changed", "changed"
	if err := j.append(stage); err != nil {
		t.Fatal(err)
	}
	if err := j.append(stale); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("stale stage accepted", err)
	}
	s, rows := journalRead(t, j)
	if len(rows) != 2 || rows[0].Participant.Participant != "alice" || s.Position != (checkpointPosition{Revision: 1, JournalSequence: 1}) {
		t.Fatal(s, rows)
	}
	s.Records[0].Changes[0].After.Participant.Participant = "snapshot-change"
	rows[0].Participant.Participant = "row-change"
	_, actual := journalRead(t, j)
	if actual[0].Participant.Participant != "alice" {
		t.Fatal("returned data aliases accepted state")
	}
	bad := checkpointFixture("group") // bob is absent: simultaneous cut must fail.
	r = journalRecord(j, "bad-graph", checkpointJournalChange{After: &bad})
	if _, err := j.stage(id, r); err == nil {
		t.Fatal("invalid graph accepted")
	}
	after, actual := journalRead(t, j)
	if len(actual) != 2 || after.Position != s.Position || after.Used != s.Used {
		t.Fatal("failed stage mutated owner")
	}
}

func TestCheckpointJournalTerminalSemanticImmutability(t *testing.T) {
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w := checkpointFixture("work")
	journalAppend(t, j, id, journalRecord(j, "admit", checkpointJournalChange{After: &w}))
	before, _ := checkpointCopyData(w, 8192)
	w.Version++
	w.Work.State, w.Work.TerminalID, w.Work.TerminalRevision, w.Work.Publication = "failed", "terminal-a", 1, "pending"
	w.Work.Error = checkpointSafeError{Category: "external_error", Infrastructure: "bounds"}
	r := journalRecord(j, "terminal", checkpointJournalChange{Before: &before, After: &w})
	r.Terminal = true
	journalAppend(t, j, id, r)
	id = journalReserve(t, j, true)
	for _, mutate := range []func(*checkpointStateRecord){
		func(v *checkpointStateRecord) { v.Work.Error.Infrastructure = "closed" },
		func(v *checkpointStateRecord) { v.Work.State = "completed" },
		func(v *checkpointStateRecord) { v.Work.TerminalID = "terminal-b" },
		func(v *checkpointStateRecord) { v.Work.TerminalRevision++ },
		func(v *checkpointStateRecord) { v.Work.Deadline = checkpointTimestamp{Present: true, Seconds: 1} },
	} {
		before, _ = checkpointCopyData(w, 8192)
		after, _ := checkpointCopyData(w, 8192)
		after.Version++
		mutate(&after)
		if _, err := j.stage(id, journalRecord(j, "rewrite", checkpointJournalChange{Before: &before, After: &after})); !errors.Is(err, errCheckpointConflict) {
			t.Fatal("terminal rewrite accepted", err)
		}
	}
	a, _ := json.Marshal(w.Work.Error)
	b, _ := json.Marshal(checkpointSafeError{Category: "external_error", Infrastructure: "closed"})
	if len(a) != len(b) {
		t.Fatal("error-substitution fixture must preserve encoded length")
	}
	before, _ = checkpointCopyData(w, 8192)
	w.Version++
	w.Work.Publication, w.Work.Settled, w.Work.OwnerRevision = "published", true, 3
	r = journalRecord(j, "settlement", checkpointJournalChange{Before: &before, After: &w})
	r.Mutation = "physical"
	r.References = []checkpointReference{{Kind: "work", ID: before.ID, Version: before.Version}}
	journalAppend(t, j, id, r)
	s, _ := journalRead(t, j)
	if s.Position != (checkpointPosition{Revision: 2, JournalSequence: 3, PhysicalVersion: 1}) {
		t.Fatal("logical and physical revisions collapsed", s.Position)
	}
	before, _ = checkpointCopyData(w, 8192)
	w.Version++
	w.Work.Settled = false
	if _, err := j.stage(id, journalRecord(j, "unsettle", checkpointJournalChange{Before: &before, After: &w})); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("settled terminal regressed", err)
	}
}

func TestCheckpointJournalBoundsReferencesAndOrdering(t *testing.T) {
	if _, ok := checkpointBudgetAdd(checkpointJournalBudget{Entries: ^uint64(0)}, checkpointJournalBudget{Entries: 1}); ok {
		t.Fatal("budget overflow")
	}
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxValidationBytes = 1 })
	if _, err := j.reserve("work", checkpointJournalBudget{1, 1, 1, 1}, checkpointJournalBudget{1, 1, 1, 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("terminal validation was not reserved", err)
	}
	j = journalFixture(t, func(o *checkpointJournalOptions) { o.MaxRecordHistory = 2 })
	id := journalReserve(t, j, true)
	w := checkpointFixture("work")
	journalAppend(t, j, id, journalRecord(j, "first", checkpointJournalChange{After: &w}))
	if _, err := j.reserve("work", checkpointJournalBudget{1, 8192, 1, 1}, checkpointJournalBudget{1, 8192, 1, 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("accepted actions could compete for an existing row's final slot", err)
	}
	before, _ := checkpointCopyData(w, 8192)
	w.Version++
	if _, err := j.stage(id, journalRecord(j, "too-many", checkpointJournalChange{Before: &before, After: &w})); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("normal append consumed terminal history slot", err)
	}
	r := journalRecord(j, "bad-reference")
	r.Mutation = "audit"
	r.References = []checkpointReference{{Kind: "work", ID: before.ID, Version: 999}}
	if _, err := j.stage(id, r); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal("reference resolved against wrong version", err)
	}
	terminal := journalRecord(j, "final-version", checkpointJournalChange{Before: &before, After: &w})
	terminal.Terminal = true
	journalAppend(t, j, id, terminal)
	for _, position := range []checkpointPosition{{JournalSequence: ^uint64(0)}, {Revision: ^uint64(0)}, {PhysicalVersion: ^uint64(0)}} {
		if _, err := checkpointJournalNext(position, "mixed"); !errors.Is(err, errCheckpointLimit) {
			t.Fatal("position overflow", err)
		}
	}
}

func TestCheckpointJournalIndependentEntryAndCutLimits(t *testing.T) {
	t.Run("small byte and maximum history bounds", func(t *testing.T) {
		j := journalFixture(t, func(o *checkpointJournalOptions) {
			o.MaxBytes, o.MaxRecordBytes = 1024, 1024
			o.MaxHistory = 1 << 24
		})
		id := journalReserveBudgets(t, j, "audit", checkpointJournalBudget{Entries: 1, Bytes: 512}, checkpointJournalBudget{Entries: 1, Bytes: 512}, true)
		r := journalRecord(j, "small")
		r.Mutation = "audit"
		journalAppend(t, j, id, r)
	})
	t.Run("multiple rows in one entry", func(t *testing.T) {
		j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxEntries = 2 })
		id := journalReserveBudgets(t, j, "cut", checkpointJournalBudget{Entries: 1, Bytes: 8192, History: 3}, checkpointJournalBudget{Entries: 1, Bytes: 8192}, true)
		p, m, w := checkpointFixture("participant"), checkpointFixture("metadata"), checkpointFixture("work")
		journalAppend(t, j, id, journalRecord(j, "cut", checkpointJournalChange{After: &p}, checkpointJournalChange{After: &m}, checkpointJournalChange{After: &w}))
		s, rows := journalRead(t, j)
		if s.Used.Entries != 1 || s.Used.History != 3 || len(rows) != 3 {
			t.Fatal("entry and row-history accounting conflated", s.Used, len(rows))
		}
	})
}

func TestCheckpointJournalApprovedContentAndNestedCollections(t *testing.T) {
	for _, shape := range []string{"long text", "deep structured"} {
		t.Run(shape, func(t *testing.T) {
			j := journalFixture(t, func(o *checkpointJournalOptions) {
				o.MaxBytes, o.MaxRecordBytes, o.MaxValidationBytes = 1<<20, 256<<10, 8<<20
				o.Content.Policy.Categories = []string{"reports"}
				o.Content.Reports = checkpointContentBounds{MaxBytes: 128 << 10, MaxDepth: 64, MaxFields: 256}
			})
			id := journalReserveBudgets(t, j, "profile", checkpointJournalBudget{Entries: 1, Bytes: 256 << 10, History: 1}, checkpointJournalBudget{Entries: 1, Bytes: 256 << 10}, true)
			row, text := checkpointFixture("profile"), ""
			row.Profile.Value.State, row.Profile.Value.Text = "included", &text
			if shape == "long text" {
				text = strings.Repeat("a", 70<<10)
			} else {
				row.Profile.Value.Structured = json.RawMessage(strings.Repeat("[", 64) + "0" + strings.Repeat("]", 64))
			}
			bad, _ := checkpointCopyData(row, 256<<10)
			if shape == "long text" {
				*bad.Profile.Value.Text = strings.Repeat("a", 129<<10)
			} else {
				bad.Profile.Value.Structured = json.RawMessage(strings.Repeat("[", 65) + "0" + strings.Repeat("]", 65))
			}
			if _, err := j.stage(id, journalRecord(j, "outside-policy", checkpointJournalChange{After: &bad})); err == nil {
				t.Fatal("journal scanner bypassed content policy")
			}
			journalAppend(t, j, id, journalRecord(j, "content", checkpointJournalChange{After: &row}))
		})
	}
}

func TestCheckpointJournalResourceDimensionsAndDuplicateTransaction(t *testing.T) {
	for _, dimension := range []string{"bytes", "history", "physical"} {
		t.Run(dimension, func(t *testing.T) {
			j := journalFixture(t, nil)
			normal := checkpointJournalBudget{2, 8192, 2, 2}
			switch dimension {
			case "bytes":
				normal.Bytes = 1
			case "history":
				normal.History = 0
			case "physical":
				normal.Physical = 0
			}
			id := journalReserveBudgets(t, j, "native", normal, checkpointJournalBudget{1, 8192, 2, 2}, false)
			physical := checkpointFixture("physical")
			r := journalRecord(j, "physical", checkpointJournalChange{After: &physical})
			r.Mutation = "physical"
			if _, err := j.stage(id, r); !errors.Is(err, errCheckpointLimit) {
				t.Fatal("stage exceeded reservation", err)
			}
			if err := j.cancel(id); err != nil {
				t.Fatal(err)
			}
		})
	}
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	r := journalRecord(j, "first")
	r.Mutation = "audit"
	journalAppend(t, j, id, r)
	r = journalRecord(j, "second")
	r.Mutation, r.TransactionID = "audit", "transaction-first"
	stage := journalStage(t, j, id, r)
	if err := j.append(stage); !errors.Is(err, errCheckpointConflict) {
		t.Fatal("transaction identity reused", err)
	}
}

func TestCheckpointJournalConcurrentSnapshots(t *testing.T) {
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			s, rows, err := j.read()
			if err != nil {
				done <- err
				return
			}
			if len(rows) != 0 || uint64(len(s.Records)) != s.Position.JournalSequence {
				done <- errors.New("partial transaction")
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 8; i++ {
		r := journalRecord(j, time.Duration(i+1).String())
		r.Mutation = "audit"
		journalAppend(t, j, id, r)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot reader did not join")
	}
}

func TestCheckpointJournalImmutableOwnerOutcomes(t *testing.T) {
	for _, kind := range []string{"proposal", "report", "genesis", "dependency", "decision", "profile", "physical", "replacement", "money", "fence"} {
		t.Run(kind, func(t *testing.T) {
			before := checkpointFixture(kind)
			switch kind {
			case "decision":
				before.Decision.State = "completed"
			case "profile":
				before.Profile.Phase = "committed"
			case "replacement":
				before.Replacement.State = "cancelled"
			case "fence":
				before.Fence.Reconciled, before.Fence.Outcome = true, "completed"
			}
			after, err := checkpointCopyData(before, 8192)
			if err != nil {
				t.Fatal(err)
			}
			after.Version++
			if !checkpointTerminalCompatible(before, after) {
				t.Fatal("unchanged immutable outcome rejected")
			}
			switch kind {
			case "proposal":
				after.Proposal.TaskID = "other-task"
			case "report":
				after.Report.Kind = "progress"
			case "genesis":
				after.Genesis.MaxWork++
			case "dependency":
				after.Dependency.Condition = uint64(WorkDependencyFailed)
			case "decision":
				after.Decision.Error.Category = "external_error"
			case "profile":
				after.Profile.Error.Category = "external_error"
			case "physical":
				after.Physical.Error.Category = "external_error"
			case "replacement":
				after.Replacement.Error.Category = "external_error"
			case "money":
				after.Money.AgentID = "other-agent"
			case "fence":
				after.Fence.Outcome = "failed"
			}
			if checkpointTerminalCompatible(before, after) {
				t.Fatal("immutable owner outcome rewritten")
			}
		})
	}
}

func TestCheckpointJournalCanonicalRecordRemainsReadable(t *testing.T) {
	for _, limit := range []uint64{2994, 8192} {
		j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxRecordBytes, o.MaxHistory, o.MaxRecordHistory = limit, 1, 1 })
		id := journalReserveBudgets(t, j, "participant", checkpointJournalBudget{Entries: 1, Bytes: 8192}, checkpointJournalBudget{Entries: 1, Bytes: 8192, History: 1}, true)
		row := checkpointFixture("participant")
		for i := 0; i < 100; i++ {
			row.Participant.Operations = append(row.Participant.Operations, fmt.Sprintf("op-%03d", i))
		}
		r := journalRecord(j, "a", checkpointJournalChange{After: &row})
		r.TransactionID, r.Terminal = "t", true
		row.ID = strings.Repeat("a", 257)
		if _, err := j.stage(id, r); err == nil {
			t.Fatal("byte scanner bypassed identifier limit")
		}
		row.ID = "record-a"
		stage, err := j.stage(id, r)
		if err == nil {
			if err := j.append(stage); err != nil {
				t.Fatal(err)
			}
		} else if limit == 8192 || !errors.Is(err, errCheckpointLimit) {
			t.Fatal(err)
		}
		s, rows := journalRead(t, j)
		if err == nil && (len(rows) != 1 || len(rows[0].Participant.Operations) != 100 || s.Records[0].ReservationID != id) || err != nil && (len(rows) != 0 || s.Used.Entries != 0) {
			t.Fatal("canonical record did not round trip", limit)
		}
	}
}

func TestCheckpointJournalProtectsAllTerminalRowHistory(t *testing.T) {
	for _, entries := range []uint64{1, 2} {
		j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxRecordHistory = entries + 1 })
		a := journalReserveBudgets(t, j, "work", checkpointJournalBudget{8, 16000, 16, 4}, checkpointJournalBudget{entries, 8192, 4, 2}, true)
		w := checkpointFixture("work")
		stage := journalStage(t, j, a, journalRecord(j, "normal", checkpointJournalChange{After: &w}))
		b := journalReserve(t, j, true)
		if tx, err := j.transaction(stage); !errors.Is(err, errCheckpointLimit) {
			if tx != nil {
				tx.abort()
			}
			t.Error("later reservation did not protect its terminal history", err)
		}
		w.Work.State, w.Work.TerminalID, w.Work.TerminalRevision, w.Work.Publication = "completed", "terminal-a", 1, "pending"
		r := journalRecord(j, "terminal-a", checkpointJournalChange{After: &w})
		r.Terminal = true
		journalAppend(t, j, a, r)
		if entries == 2 {
			before, _ := checkpointCopyData(w, 8192)
			w.Version++
			journalAppend(t, j, b, journalRecord(j, "after-unused-release", checkpointJournalChange{Before: &before, After: &w}))
		}
		before, _ := checkpointCopyData(w, 8192)
		w.Version++
		w.Work.Publication, w.Work.Settled = "published", true
		r = journalRecord(j, "terminal-b", checkpointJournalChange{Before: &before, After: &w})
		r.Terminal = true
		journalAppend(t, j, b, r)
		s, rows := journalRead(t, j)
		if s.Reserved != (checkpointJournalBudget{}) || !rows[0].Work.Settled {
			t.Fatal("accepted terminal capacity was not preserved", s.Reserved)
		}
	}
}

func TestCheckpointJournalTerminalPublicationProgress(t *testing.T) {
	before := checkpointFixture("work")
	before.Work.State, before.Work.TerminalID, before.Work.TerminalRevision = "completed", "terminal-a", 1
	for _, state := range []string{"not_ready", "pending", "published", "overflow"} {
		after, err := checkpointCopyData(before, 8192)
		if err != nil {
			t.Fatal(err)
		}
		after.Work.Publication = state
		if !checkpointTerminalCompatible(before, after) {
			t.Fatal("publication progress changed semantic terminal result", state)
		}
	}
	before.Work.Publication, before.Work.OwnerRevision = "pending", 4
	after, _ := checkpointCopyData(before, 8192)
	after.Work.Publication = "not_ready"
	if checkpointTerminalCompatible(before, after) {
		t.Fatal("publication readiness regressed")
	}
	after.Work.Publication, after.Work.OwnerRevision = "published", 3
	if checkpointTerminalCompatible(before, after) {
		t.Fatal("owner revision regressed")
	}
}

func TestCheckpointJournalTransactionCommitAndAbort(t *testing.T) {
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w := checkpointFixture("work")
	stage := journalStage(t, j, id, journalRecord(j, "atomic", checkpointJournalChange{After: &w}))
	tx, err := j.transaction(stage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tx.abort)
	if j.mu.TryLock() {
		j.mu.Unlock()
		t.Fatal("transaction did not hold journal publication lock")
	}
	tx.abort()
	s, rows := journalRead(t, j)
	if len(rows) != 0 || s.Position != (checkpointPosition{}) || s.Used != (checkpointJournalBudget{}) {
		t.Fatal("aborted transaction published partial history")
	}
	tx, err = j.transaction(stage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tx.abort)
	// Original-owner writes happen here after successful preflight, with no
	// fallible journal operation between those writes and publication.
	ownerRevision := uint64(1)
	tx.commit()
	tx.commit() // A consumed transaction cannot commit its accounting twice.
	s, rows = journalRead(t, j)
	if len(rows) != 1 || len(s.Records) != 1 || s.Position.Revision != ownerRevision || s.Used.Entries != 1 {
		t.Fatal("atomic transaction was not published exactly once")
	}
}

func TestCheckpointJournalRequestGraphFailureIsAtomic(t *testing.T) {
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w, root, child := checkpointFixture("work"), checkpointFixture("decision"), checkpointFixture("decision")
	root.ID, root.Decision.RequestID, root.Decision.RootID = "root-row", "root", "root"
	child.ID, child.Decision.RequestID, child.Decision.RootID, child.Decision.ParentID = "child-row", "child", "root", "child"
	r := journalRecord(j, "requests", checkpointJournalChange{After: &w}, checkpointJournalChange{After: &root}, checkpointJournalChange{After: &child})
	before, _ := journalRead(t, j)
	if _, err := j.stage(id, r); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal("self-parent request admitted", err)
	}
	after, rows := journalRead(t, j)
	if len(rows) != 0 || after.Position != before.Position || after.Used != before.Used || after.Reserved != before.Reserved || after.ValidationUsed != before.ValidationUsed {
		t.Fatal("invalid request graph changed journal state")
	}
	child.Decision.ParentID = "root"
	journalAppend(t, j, id, r)
	s, rows := journalRead(t, j)
	validation := s.Used.Bytes
	for _, row := range rows {
		size, _ := checkpointGraphRecordBytes(row)
		validation += size
	}
	if len(rows) != 3 || s.ValidationUsed != validation {
		t.Fatal("valid simultaneous request cut or validation-byte accounting", len(rows), s.ValidationUsed, validation)
	}
}
