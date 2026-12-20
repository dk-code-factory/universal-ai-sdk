package agents

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func journalFailIf(t *testing.T, failed bool, args ...any) {
	t.Helper()
	if failed {
		t.Fatal(args...)
	}
}
func journalError(t *testing.T, err, want error, args ...any) {
	t.Helper()
	journalFailIf(t, !errors.Is(err, want), append(args, err)...)
}
func journalCompatible(t *testing.T, before, after checkpointStateRecord, want bool) {
	t.Helper()
	got := checkpointTerminalCompatible(before, after)
	journalFailIf(t, got != want, fmt.Sprintf("%s terminal compatibility=%v, want %v", before.Kind, got, want))
}
func journalFixture(t *testing.T, edit func(*checkpointJournalOptions)) *checkpointJournal {
	t.Helper()
	o := checkpointJournalOptions{MaxEntries: 32, MaxBytes: 64 << 10, MaxHistory: 64, MaxPhysical: 16, MaxReservations: 8, MaxRecordBytes: 8 << 10, MaxRecordHistory: 16, MaxValidationBytes: 1 << 20}
	if edit != nil {
		edit(&o)
	}
	j, err := newCheckpointJournal("origin-a", o)
	journalError(t, err, nil)
	return j
}

func TestCheckpointJournalAuditKeepsRowSliceIndependent(t *testing.T) {
	t.Parallel()
	for _, rows := range [][]checkpointStateRecord{nil, {}, {checkpointFixture("participant")}} {
		for _, changes := range [][]checkpointJournalChange{nil, {}} {
			for _, recovery := range []bool{false, true} {
				want := append([]checkpointStateRecord{}, rows...)
				got, err := checkpointJournalApply(rows, changes, 0, recovery)
				journalError(t, err, nil)
				journalFailIf(t, got == nil || !reflect.DeepEqual(got, want), "audit changed the row slice", got)
				if len(got) != 0 {
					got[0].ID = "caller-edited"
					journalFailIf(t, !reflect.DeepEqual(rows, want), "audit row slice aliases its input")
				}
			}
		}
	}
}

func TestCheckpointJournalKeepsActiveStageHistoryImmutable(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	first := checkpointFixture("participant")
	journalAppend(t, j, id, journalRecord(j, "first", checkpointJournalChange{After: &first}))
	old, oldSizes := j.history, j.rowBytes
	before := j.rows[0]
	after, err := checkpointCopyData(before, 1<<20)
	journalError(t, err, nil)
	after.Version++
	after.Participant.MembershipRevision++
	// Retain the same map snapshot an overlapping stage holds during validation.
	j.readers = 1
	journalAppend(t, j, id, journalRecord(j, "next", checkpointJournalChange{Before: &before, After: &after}))
	j.readers = 0
	journalFailIf(t, len(old) != 1 || len(oldSizes) != 1 || len(j.history) != 2 || len(j.rowBytes) != 1, "commit mutated an active stage snapshot")
}
func journalReserve(t *testing.T, j *checkpointJournal, accept bool) string {
	t.Helper()
	return journalReserveBudgets(t, j, "work", checkpointJournalBudget{8, 16000, 16, 4}, checkpointJournalBudget{1, 8192, 4, 2}, accept)
}
func journalReserveBudgets(t *testing.T, j *checkpointJournal, kind string, normal, terminal checkpointJournalBudget, accept bool) string {
	t.Helper()
	id, err := j.reserve(kind, normal, terminal)
	journalError(t, err, nil)
	if accept {
		journalError(t, j.accept(id), nil)
	}
	return id
}
func journalRecord(j *checkpointJournal, id string, changes ...checkpointJournalChange) checkpointJournalRecord {
	j.mu.Lock()
	position := j.snapshot.Position
	j.mu.Unlock()
	mutation := "logical"
	if len(changes) == 0 {
		mutation = "audit"
	}
	return checkpointJournalRecord{ID: id, TransactionID: "transaction-" + id, Owner: "work", Kind: "observation", Mutation: mutation, Disposition: "applied", Before: position, Changes: changes, Error: checkpointSafeError{Category: "none"}}
}
func journalStage(t *testing.T, j *checkpointJournal, id string, record checkpointJournalRecord) *checkpointJournalStage {
	t.Helper()
	stage, err := j.stage(id, record)
	journalError(t, err, nil)
	return stage
}

// A nil expected category matches any failed stage.
func journalStageError(t *testing.T, j *checkpointJournal, id string, record checkpointJournalRecord, want error, why string) {
	t.Helper()
	_, err := j.stage(id, record)
	journalFailIf(t, err == nil || want != nil && !errors.Is(err, want), why, err)
}
func journalAppend(t *testing.T, j *checkpointJournal, id string, record checkpointJournalRecord) {
	t.Helper()
	journalError(t, j.append(journalStage(t, j, id, record)), nil)
}
func journalRead(t *testing.T, j *checkpointJournal) (checkpointJournalSnapshot, []checkpointStateRecord) {
	t.Helper()
	s, rows, err := j.read()
	journalError(t, err, nil)
	return s, rows
}

func TestCheckpointJournalRejectedReservationsRefund(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxReservations = 1 })
	for i := 0; i < 100; i++ {
		id := journalReserve(t, j, false)
		journalError(t, j.cancel(id), nil)
	}
	s, _ := journalRead(t, j)
	journalFailIf(t, s.Used != (checkpointJournalBudget{}) || s.Reserved != (checkpointJournalBudget{}) || s.ValidationUsed != 0 || s.ValidationReserved != 0 || len(s.Reservations) != 0, "provisional rejection retained capacity", s)
	id := journalReserve(t, j, true)
	journalError(t, j.cancel(id), errCheckpointConflict, "accepted terminal capacity was released")
	_, err := j.reserve("work", checkpointJournalBudget{1, 1000, 1, 1}, checkpointJournalBudget{1, 1000, 1, 1})
	journalError(t, err, errCheckpointLimit, "reservation bound")
}

func TestCheckpointJournalTerminalCapacityAndAcceptedUsage(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxEntries = 2 })
	id := journalReserveBudgets(t, j, "work", checkpointJournalBudget{1, 8192, 1, 1}, checkpointJournalBudget{1, 8192, 1, 1}, false)
	stage := journalStage(t, j, id, journalRecord(j, "admit"))
	journalError(t, j.append(stage), errCheckpointConflict, "unaccepted append")
	journalError(t, j.accept(id), nil)
	journalError(t, j.append(stage), nil)
	s, _ := journalRead(t, j)
	journalFailIf(t, s.Used.Entries != 1 || s.Reserved.Entries != 1 || s.ValidationReserved == 0, "accepted usage or terminal reservation", s)
	r := journalRecord(j, "extra")
	journalStageError(t, j, id, r, errCheckpointLimit, "normal append consumed terminal capacity")
	r.ID, r.TransactionID, r.Terminal = "finish", "transaction-finish", true
	journalAppend(t, j, id, r)
	s, _ = journalRead(t, j)
	journalFailIf(t, s.Used.Entries != 2 || s.Reserved != (checkpointJournalBudget{}) || s.ValidationReserved != 0 || s.Reservations[0].Consumed != s.Used, "terminal accounting", s)
	journalError(t, j.accept(id), errCheckpointConflict, "finished action reopened")
}

func TestCheckpointJournalAtomicCutsStaleStagesAndCopies(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	p, m := checkpointFixture("participant"), checkpointFixture("metadata")
	p.ID, m.ID = "participant-a", "metadata-a"
	r := journalRecord(j, "introduce", checkpointJournalChange{After: &p}, checkpointJournalChange{After: &m})
	stage := journalStage(t, j, id, r)
	stale := journalStage(t, j, id, r)
	// Mutation of caller data after staging cannot alter the accepted cut.
	p.Participant.Participant, m.Metadata.Participant = "changed", "changed"
	journalError(t, j.append(stage), nil)
	journalError(t, j.append(stale), errCheckpointConflict, "stale stage accepted")
	s, rows := journalRead(t, j)
	journalFailIf(t, len(rows) != 2 || rows[0].Participant.Participant != "alice" || s.Position != (checkpointPosition{Revision: 1, JournalSequence: 1}), s, rows)
	s.Records[0].Changes[0].After.Participant.Participant = "snapshot-change"
	rows[0].Participant.Participant = "row-change"
	_, actual := journalRead(t, j)
	journalFailIf(t, actual[0].Participant.Participant != "alice", "returned data aliases accepted state")
	bad := checkpointFixture("group") // bob is absent: simultaneous cut must fail.
	journalStageError(t, j, id, journalRecord(j, "bad-graph", checkpointJournalChange{After: &bad}), nil, "invalid graph accepted")
	after, actual := journalRead(t, j)
	journalFailIf(t, len(actual) != 2 || after.Position != s.Position || after.Used != s.Used, "failed stage mutated owner")
}

func TestCheckpointJournalTerminalSemanticImmutability(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w, profile := checkpointFixture("work"), checkpointFixture("profile")
	profile.ID, profile.Profile.Phase = "history-profile", "committed"
	profile.Profile.SourceIDs = []checkpointReference{{"work", w.ID, 999}}
	admit := journalRecord(j, "admit", checkpointJournalChange{After: &w}, checkpointJournalChange{After: &profile})
	journalStageError(t, j, id, admit, errCheckpointInvalid, "unknown historical source admitted")
	profile.Profile.SourceIDs[0] = checkpointReference{"work", "missing-work", 1}
	journalStageError(t, j, id, admit, errCheckpointInvalid, "missing historical source admitted")
	profile.Profile.SourceIDs[0] = checkpointReference{"work", w.ID, 1}
	journalAppend(t, j, id, admit)
	profile.Profile.SourceIDs[0].Version = 999 // Caller data must not alias retained admission evidence.
	before, _ := checkpointCopyData(w, 8192)
	w.Version++
	w.Work.State, w.Work.TerminalID, w.Work.TerminalRevision, w.Work.Publication = "failed", "terminal-a", 1, "pending"
	w.Work.Error = checkpointSafeError{Category: "external_error", Infrastructure: "bounds"}
	r := journalRecord(j, "terminal", checkpointJournalChange{Before: &before, After: &w})
	r.Terminal = true
	journalAppend(t, j, id, r)
	id = journalReserve(t, j, true)
	_, rows := journalRead(t, j)
	journalError(t, checkpointValidateRecordCut(rows, j.snapshot.Options.Content, checkpointReadLimits{}), errCheckpointInvalid, "standalone current cut accepted an old version")
	journalFailIf(t, rows[1].Profile.SourceIDs[0].Version != 1, "historical source identity was rewritten")
	readset := journalRecord(j, "old-readset")
	readset.References = []checkpointReference{{"work", w.ID, 1}}
	journalStageError(t, j, id, readset, errCheckpointInvalid, "transaction read set accepted a historical cut")
	decision := checkpointFixture("decision")
	decision.Decision.RootID = decision.Decision.RequestID
	decision.Decision.EffectIDs = []checkpointReference{{"work", w.ID, 1}}
	change := journalRecord(j, "known-old", checkpointJournalChange{After: &decision})
	journalStageError(t, j, id, change, errCheckpointInvalid, "new row accepted a known old reference")
	decision.Decision.EffectIDs[0].Version = w.Version
	journalAppend(t, j, id, change)
	oldDecision, _ := checkpointCopyData(decision, 8192)
	decision.Version++
	decision.Decision.EffectIDs[0].Version = 1
	change = journalRecord(j, "changed-old", checkpointJournalChange{Before: &oldDecision, After: &decision})
	journalStageError(t, j, id, change, errCheckpointInvalid, "changed row accepted a known old reference")
	decision.Decision.EffectIDs[0].Version = w.Version
	decision.Decision.WorkID = "missing-work"
	journalStageError(t, j, id, change, errCheckpointInvalid, "historical row bypassed current natural foreign keys")
	decision.Decision.WorkID = w.Work.WorkID
	journalStage(t, j, id, change)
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
		journalStageError(t, j, id, journalRecord(j, "rewrite", checkpointJournalChange{Before: &before, After: &after}), errCheckpointConflict, "terminal rewrite accepted")
	}
	a, _ := json.Marshal(w.Work.Error)
	b, _ := json.Marshal(checkpointSafeError{Category: "external_error", Infrastructure: "closed"})
	journalFailIf(t, len(a) != len(b), "error-substitution fixture must preserve encoded length")
	before, _ = checkpointCopyData(w, 8192)
	w.Version++
	w.Work.Publication, w.Work.Settled, w.Work.OwnerRevision = "published", true, 3
	r = journalRecord(j, "settlement", checkpointJournalChange{Before: &before, After: &w})
	r.Mutation = "physical"
	r.References = []checkpointReference{{Kind: "work", ID: before.ID, Version: before.Version}}
	journalAppend(t, j, id, r)
	s, _ := journalRead(t, j)
	journalFailIf(t, s.Position != (checkpointPosition{Revision: 3, JournalSequence: 4, PhysicalVersion: 1}), "logical and physical revisions collapsed", s.Position)
	before, _ = checkpointCopyData(w, 8192)
	w.Version++
	w.Work.Settled = false
	journalStageError(t, j, id, journalRecord(j, "unsettle", checkpointJournalChange{Before: &before, After: &w}), errCheckpointConflict, "settled terminal regressed")
}

func TestCheckpointJournalProposalRetainsOriginalGroupMembership(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	admit := journalRecord(j, "admit")
	admit.Mutation = "logical"
	for _, row := range checkpointGraphFixture() {
		if checkpointOneOf(row.Kind, "participant", "work", "assignment", "group", "proposal") {
			admit.Changes = append(admit.Changes, checkpointJournalChange{After: &row})
		}
	}
	journalAppend(t, j, id, admit)
	_, rows := journalRead(t, j)
	group, _ := checkpointCopyData(*checkpointGraphRow(rows, "group"), 8192)
	before := *checkpointGraphRow(rows, "group")
	group.Version++
	group.Group.Participants = []string{"alice"}
	journalAppend(t, j, id, journalRecord(j, "membership", checkpointJournalChange{Before: &before, After: &group}))
	_, rows = journalRead(t, j)
	proposal := checkpointGraphRow(rows, "proposal")
	journalFailIf(t, len(proposal.Proposal.Candidates) != 1 || proposal.Proposal.Candidates[0].Participant != "bob", "original proposal changed with group membership")
	journalError(t, checkpointValidateRecordCut(rows, j.snapshot.Options.Content, checkpointReadLimits{}), errCheckpointInvalid, "standalone cut accepted removed group membership")
	readset := journalRecord(j, "old-group")
	readset.References = []checkpointReference{{"group", before.ID, before.Version}}
	journalStageError(t, j, id, readset, errCheckpointInvalid, "read set accepted historical group")
	newProposal, _ := checkpointCopyData(*proposal, 8192)
	newProposal.ID, newProposal.Proposal.ProposalID = "new-proposal", "new-proposal"
	journalStageError(t, j, id, journalRecord(j, "new-proposal", checkpointJournalChange{After: &newProposal}), errCheckpointInvalid, "new proposal reused historical membership")
	proposal.Version++
	journalError(t, checkpointValidateRecordCutHistory(rows, j.snapshot.Options.Content, checkpointReadLimits{}, j.history), errCheckpointInvalid, "changed proposal reused historical membership")
	proposal.Version--
	deadline := proposal.Proposal.Deadline
	proposal.Proposal.Deadline = checkpointTimestamp{Present: true, Seconds: 1}
	journalError(t, checkpointValidateStateRecord(*proposal, j.snapshot.Options.Content, checkpointReadLimits{}), nil)
	journalError(t, checkpointValidateRecordCutHistory(rows, j.snapshot.Options.Content, checkpointReadLimits{}, j.history), errCheckpointInvalid, "altered admission payload reused historical membership")
	proposal.Proposal.Deadline = deadline
	groupRow := checkpointGraphRow(rows, "group")
	groupRow.Group.Name = "other-team"
	journalError(t, checkpointValidateRecordCutHistory(rows, j.snapshot.Options.Content, checkpointReadLimits{}, j.history), errCheckpointInvalid, "historical proposal bypassed current group identity")
	groupRow.Group.Name = "team"
	changed, _ := checkpointCopyData(*proposal, 8192)
	changed.Version++
	changed.Proposal.Group = ""
	journalStageError(t, j, id, journalRecord(j, "rewrite-proposal", checkpointJournalChange{Before: proposal, After: &changed}), errCheckpointConflict, "historical proposal was rewritten")
}

func TestCheckpointJournalBoundsReferencesAndOrdering(t *testing.T) {
	t.Parallel()
	_, ok := checkpointBudgetAdd(checkpointJournalBudget{Entries: ^uint64(0)}, checkpointJournalBudget{Entries: 1})
	journalFailIf(t, ok, "budget overflow")
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxValidationBytes = 1 })
	_, err := j.reserve("work", checkpointJournalBudget{1, 1, 1, 1}, checkpointJournalBudget{1, 1, 1, 1})
	journalError(t, err, errCheckpointLimit, "terminal validation was not reserved")
	j = journalFixture(t, func(o *checkpointJournalOptions) { o.MaxRecordHistory = 2 })
	id := journalReserve(t, j, true)
	w := checkpointFixture("work")
	journalAppend(t, j, id, journalRecord(j, "first", checkpointJournalChange{After: &w}))
	_, err = j.reserve("work", checkpointJournalBudget{1, 8192, 1, 1}, checkpointJournalBudget{1, 8192, 1, 1})
	journalError(t, err, errCheckpointLimit, "accepted actions could compete for an existing row's final slot")
	before, _ := checkpointCopyData(w, 8192)
	w.Version++
	journalStageError(t, j, id, journalRecord(j, "too-many", checkpointJournalChange{Before: &before, After: &w}), errCheckpointLimit, "normal append consumed terminal history slot")
	r := journalRecord(j, "bad-reference")
	r.References = []checkpointReference{{Kind: "work", ID: before.ID, Version: 999}}
	journalStageError(t, j, id, r, errCheckpointInvalid, "reference resolved against wrong version")
	terminal := journalRecord(j, "final-version", checkpointJournalChange{Before: &before, After: &w})
	terminal.Terminal = true
	journalAppend(t, j, id, terminal)
	for _, position := range []checkpointPosition{{JournalSequence: ^uint64(0)}, {Revision: ^uint64(0)}, {PhysicalVersion: ^uint64(0)}} {
		_, err := checkpointJournalNext(position, "mixed")
		journalError(t, err, errCheckpointLimit, "position overflow")
	}
}

func TestCheckpointJournalIndependentEntryAndCutLimits(t *testing.T) {
	t.Parallel()
	t.Run("small byte and maximum history bounds", func(t *testing.T) {
		j := journalFixture(t, func(o *checkpointJournalOptions) {
			o.MaxBytes, o.MaxRecordBytes = 1024, 1024
			o.MaxHistory = 1 << 24
		})
		id := journalReserveBudgets(t, j, "audit", checkpointJournalBudget{Entries: 1, Bytes: 512}, checkpointJournalBudget{Entries: 1, Bytes: 512}, true)
		journalAppend(t, j, id, journalRecord(j, "small"))
	})
	t.Run("multiple rows in one entry", func(t *testing.T) {
		j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxEntries = 2 })
		id := journalReserveBudgets(t, j, "cut", checkpointJournalBudget{Entries: 1, Bytes: 8192, History: 3}, checkpointJournalBudget{Entries: 1, Bytes: 8192}, true)
		p, m, w := checkpointFixture("participant"), checkpointFixture("metadata"), checkpointFixture("work")
		journalAppend(t, j, id, journalRecord(j, "cut", checkpointJournalChange{After: &p}, checkpointJournalChange{After: &m}, checkpointJournalChange{After: &w}))
		s, rows := journalRead(t, j)
		journalFailIf(t, s.Used.Entries != 1 || s.Used.History != 3 || len(rows) != 3, "entry and row-history accounting conflated", s.Used, len(rows))
	})
}

func TestCheckpointJournalApprovedContentAndNestedCollections(t *testing.T) {
	t.Parallel()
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
			journalStageError(t, j, id, journalRecord(j, "outside-policy", checkpointJournalChange{After: &bad}), nil, "journal scanner bypassed content policy")
			journalAppend(t, j, id, journalRecord(j, "content", checkpointJournalChange{After: &row}))
		})
	}
}

func TestCheckpointJournalResourceDimensionsAndDuplicateTransaction(t *testing.T) {
	t.Parallel()
	for dimension, normal := range map[string]checkpointJournalBudget{
		"bytes":    {2, 1, 2, 2},
		"history":  {2, 8192, 0, 2},
		"physical": {2, 8192, 2, 0},
	} {
		t.Run(dimension, func(t *testing.T) {
			j := journalFixture(t, nil)
			id := journalReserveBudgets(t, j, "native", normal, checkpointJournalBudget{1, 8192, 2, 2}, false)
			physical := checkpointFixture("physical")
			r := journalRecord(j, "physical", checkpointJournalChange{After: &physical})
			r.Mutation = "physical"
			journalStageError(t, j, id, r, errCheckpointLimit, "stage exceeded reservation")
			journalError(t, j.cancel(id), nil)
		})
	}
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	journalAppend(t, j, id, journalRecord(j, "first"))
	r := journalRecord(j, "second")
	r.TransactionID = "transaction-first"
	stage := journalStage(t, j, id, r)
	journalError(t, j.append(stage), errCheckpointConflict, "transaction identity reused")
}

func TestCheckpointJournalConcurrentSnapshots(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	observer := &checkpointNativeObserver{journal: j}
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			if err := observer.outcome(Result{}, nil); err != nil {
				done <- err
				return
			}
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
	t.Cleanup(func() {
		select {
		case err := <-done:
			journalError(t, err, nil)
		case <-time.After(3 * time.Second):
			t.Fatal("snapshot reader did not join")
		}
	})
	for i := 0; i < 8; i++ {
		b, err := j.beginBatch()
		journalError(t, err, nil)
		defer b.abort()
		journalAppend(t, b.draft, id, journalRecord(b.draft, time.Duration(i+1).String()))
		b.commit()
	}
}

func TestCheckpointJournalImmutableOwnerOutcomes(t *testing.T) {
	t.Parallel()
	for kind, mutations := range map[string][]func(*checkpointStateRecord){
		"proposal":   {func(v *checkpointStateRecord) { v.Proposal.TaskID = "other-task" }},
		"report":     {func(v *checkpointStateRecord) { v.Report.Kind = "progress" }},
		"genesis":    {func(v *checkpointStateRecord) { v.Genesis.MaxWork++ }},
		"dependency": {func(v *checkpointStateRecord) { v.Dependency.Condition = uint64(WorkDependencyFailed) }},
		"decision":   {func(v *checkpointStateRecord) { v.Decision.Error.Category = "external_error" }},
		"profile":    {func(v *checkpointStateRecord) { v.Profile.Error.Category = "external_error" }},
		"physical": {
			func(v *checkpointStateRecord) { v.Physical.Error.Category = "external_error" },
			func(v *checkpointStateRecord) { v.Physical.TaskID = "changed-task" },
			func(v *checkpointStateRecord) { v.Physical.AgentID = "changed-agent" },
			func(v *checkpointStateRecord) { v.Physical.Retired = false },
		},
		"grant": {func(v *checkpointStateRecord) { v.Grant.State = "active" }},
		"money": {func(v *checkpointStateRecord) { v.Money.AgentID = "other-agent" }},
		"effect": {
			func(v *checkpointStateRecord) { v.Effect.State = "completed" },
			func(v *checkpointStateRecord) { v.Effect.Resource = "data" },
		},
		"replacement": {
			func(v *checkpointStateRecord) { v.Replacement.Error.Category = "external_error" },
			func(v *checkpointStateRecord) { v.Replacement.CandidateAgentID = "changed-agent" },
			func(v *checkpointStateRecord) { v.Replacement.FactoryReturned = false },
			func(v *checkpointStateRecord) { v.Replacement.FactoryError.Category = "external_error" },
		},
		"fence": {
			func(v *checkpointStateRecord) { v.Fence.Outcome = "failed" },
			func(v *checkpointStateRecord) { v.Fence.TaskIDs[0] = "changed-task" },
			func(v *checkpointStateRecord) { v.Fence.TaskIDs = nil },
			func(v *checkpointStateRecord) { v.Fence.PhysicalSettled = false },
		},
	} {
		t.Run(kind, func(t *testing.T) {
			before := checkpointFixture(kind)
			switch kind {
			case "decision":
				before.Decision.State = "completed"
			case "profile":
				before.Profile.Phase = "committed"
			case "grant":
				before.Grant.State = "revoked"
			case "effect":
				before.Effect.State, before.Effect.Settled = "unresolved", true
			case "physical":
				before.Physical.Accepted, before.Physical.Acceptance, before.Physical.TaskID, before.Physical.AgentID, before.Physical.Retired = true, "accepted", "task-a", "agent-a", true
			case "replacement":
				before.Replacement.State = "cancelled"
			case "fence":
				before.Fence.Reconciled, before.Fence.Outcome = true, "completed"
				before.Fence.TaskIDs = []string{"existing-task"}
			}
			known, err := checkpointCopyData(before, 8192)
			journalError(t, err, nil)
			known.Version++
			if kind == "replacement" {
				known.Replacement.FactoryReturned, known.Replacement.CandidateAgentID = true, "late-agent"
			} else if kind == "fence" {
				known.Fence.TaskIDs = []string{"existing-task", "late-task"}
				journalCompatible(t, before, known, true) // Tasks can arrive before physical settlement.
				known.Fence.PhysicalSettled = true
			}
			journalCompatible(t, before, known, true)
			for _, mutate := range mutations {
				after, err := checkpointCopyData(known, 8192)
				journalError(t, err, nil)
				mutate(&after)
				journalCompatible(t, known, after, false)
			}
		})
	}
}

func TestCheckpointJournalCanonicalRecordRemainsReadable(t *testing.T) {
	t.Parallel()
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
		journalStageError(t, j, id, r, nil, "byte scanner bypassed identifier limit")
		row.ID = "record-a"
		stage, err := j.stage(id, r)
		if err == nil {
			journalError(t, j.append(stage), nil)
		} else if limit == 8192 || !errors.Is(err, errCheckpointLimit) {
			t.Fatal(err)
		}
		s, rows := journalRead(t, j)
		journalFailIf(t, err == nil && (len(rows) != 1 || len(rows[0].Participant.Operations) != 100 || s.Records[0].ReservationID != id) || err != nil && (len(rows) != 0 || s.Used.Entries != 0), "canonical record did not round trip", limit)
	}
}

func TestCheckpointJournalProtectsAllTerminalRowHistory(t *testing.T) {
	t.Parallel()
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
		journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || !rows[0].Work.Settled, "accepted terminal capacity was not preserved", s.Reserved)
	}
}

func TestCheckpointJournalTerminalPublicationProgress(t *testing.T) {
	t.Parallel()
	before := checkpointFixture("work")
	before.Work.State, before.Work.TerminalID, before.Work.TerminalRevision = "completed", "terminal-a", 1
	for _, state := range []string{"not_ready", "pending", "published", "overflow"} {
		after, err := checkpointCopyData(before, 8192)
		journalError(t, err, nil)
		after.Work.Publication = state
		journalCompatible(t, before, after, true)
	}
	before.Work.Publication, before.Work.OwnerRevision = "pending", 4
	after, _ := checkpointCopyData(before, 8192)
	after.Work.Publication = "not_ready"
	journalCompatible(t, before, after, false)
	after.Work.Publication, after.Work.OwnerRevision = "published", 3
	journalCompatible(t, before, after, false)
}

func TestCheckpointJournalTransactionCommitAndAbort(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w := checkpointFixture("work")
	stage := journalStage(t, j, id, journalRecord(j, "atomic", checkpointJournalChange{After: &w}))
	tx, err := j.transaction(stage)
	journalError(t, err, nil)
	t.Cleanup(tx.abort)
	if j.mu.TryLock() {
		j.mu.Unlock()
		t.Fatal("transaction did not hold journal publication lock")
	}
	tx.abort()
	s, rows := journalRead(t, j)
	journalFailIf(t, len(rows) != 0 || s.Position != (checkpointPosition{}) || s.Used != (checkpointJournalBudget{}), "aborted transaction published partial history")
	tx, err = j.transaction(stage)
	journalError(t, err, nil)
	t.Cleanup(tx.abort)
	// Original-owner writes happen here after successful preflight, with no
	// fallible journal operation between those writes and publication.
	ownerRevision := uint64(1)
	tx.commit()
	tx.commit() // A consumed transaction cannot commit its accounting twice.
	s, rows = journalRead(t, j)
	journalFailIf(t, len(rows) != 1 || len(s.Records) != 1 || s.Position.Revision != ownerRevision || s.Used.Entries != 1, "atomic transaction was not published exactly once")
}

func TestCheckpointJournalRequestGraphFailureIsAtomic(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	w, root, child := checkpointFixture("work"), checkpointFixture("decision"), checkpointFixture("decision")
	root.ID, root.Decision.RequestID, root.Decision.RootID = "root-row", "root", "root"
	child.ID, child.Decision.RequestID, child.Decision.RootID, child.Decision.ParentID = "child-row", "child", "root", "child"
	r := journalRecord(j, "requests", checkpointJournalChange{After: &w}, checkpointJournalChange{After: &root}, checkpointJournalChange{After: &child})
	before, _ := journalRead(t, j)
	journalStageError(t, j, id, r, errCheckpointInvalid, "self-parent request admitted")
	after, rows := journalRead(t, j)
	journalFailIf(t, len(rows) != 0 || after.Position != before.Position || after.Used != before.Used || after.Reserved != before.Reserved || after.ValidationUsed != before.ValidationUsed, "invalid request graph changed journal state")
	child.Decision.ParentID = "root"
	journalAppend(t, j, id, r)
	s, rows := journalRead(t, j)
	validation := s.Used.Bytes
	for _, row := range rows {
		size, _ := checkpointGraphRecordBytes(row)
		validation += size
	}
	journalFailIf(t, len(rows) != 3 || s.ValidationUsed != validation, "valid simultaneous request cut or validation-byte accounting", len(rows), s.ValidationUsed, validation)
	root.Decision.State = "repair"
	child, _ = checkpointCopyData(root, 8192)
	child.Decision.State = "revised"
	journalCompatible(t, root, child, true)
	root.Decision.Kind, child.Decision.Kind = "revise", "revise"
	journalCompatible(t, root, child, false)
}

func TestCheckpointJournalOptionsReadIsolation(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, func(o *checkpointJournalOptions) {
		o.MaxBytes, o.MaxRecordBytes = 1024, 1024
		label := strings.Repeat("a", 256)
		o.PolicyRequirements = []CheckpointPolicyRequirement{{"status_policy", label, label}, {"grant_validator", label, label}}
		o.Content.Policy.Categories, o.Content.Policy.MetadataKeys = []string{"metadata", "reports"}, []string{"team"}
		o.Content.Reports = checkpointContentBounds{MaxBytes: 16 << 20, MaxDepth: 64, MaxFields: 65536}
	})
	want, _ := json.Marshal(j.snapshot.Options)
	for i := 0; i < 2; i++ {
		s, _ := journalRead(t, j)
		actual, _ := json.Marshal(s.Options)
		journalFailIf(t, len(s.Records) != i || string(actual) != string(want), "options changed across reads", s.Options)
		s.Options.PolicyRequirements[0].HostID, s.Options.Content.Policy.Categories[0] = "changed", "handoff"
		s.Options.Content.Policy.MetadataKeys[0] = "changed"
		if i == 0 {
			id := journalReserveBudgets(t, j, "audit", checkpointJournalBudget{Entries: 1, Bytes: 512}, checkpointJournalBudget{Entries: 1, Bytes: 512}, true)
			journalAppend(t, j, id, journalRecord(j, "audit"))
		}
	}
}

func TestCheckpointJournalTerminalGrantAndPhysicalHistory(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	p, w, grant, physical := checkpointFixture("participant"), checkpointFixture("work"), checkpointFixture("grant"), checkpointFixture("physical")
	p.ID, w.ID, physical.ID = "participant-a", "work-a", "physical-a"
	journalAppend(t, j, id, journalRecord(j, "dependencies", checkpointJournalChange{After: &p}, checkpointJournalChange{After: &w}))
	var before [2]*checkpointStateRecord
	for i, state := range []string{"requested", "approved", "active", "revoked"} {
		grant.Version, physical.Version = uint64(i+1), uint64(i+1)
		grant.Grant.State = state
		physical.Physical.Accounting = []string{"unknown", "pending", "observed", "observed"}[i]
		if i > 0 {
			physical.Physical.Accepted, physical.Physical.Acceptance, physical.Physical.TaskID, physical.Physical.AgentID = true, "accepted", "task-a", "agent-a"
		}
		r := journalRecord(j, state, checkpointJournalChange{Before: before[0], After: &grant}, checkpointJournalChange{Before: before[1], After: &physical})
		r.Terminal = i == 3
		journalAppend(t, j, id, r)
		_, rows := journalRead(t, j)
		before = [2]*checkpointStateRecord{checkpointGraphRow(rows, "grant"), checkpointGraphRow(rows, "physical")}
	}
	id = journalReserve(t, j, true)
	for i, row := range []checkpointStateRecord{grant, physical} {
		row.Version++
		if i == 0 {
			row.Grant.State = "active"
		} else {
			row.Physical.TaskID, row.Physical.AgentID = "task-b", "agent-b"
		}
		journalStageError(t, j, id, journalRecord(j, "rewrite-"+row.Kind, checkpointJournalChange{Before: before[i], After: &row}), errCheckpointConflict, "terminal attribution or grant outcome rewritten")
	}
	settled := *before[1].Physical
	settled.Settled, settled.Retired, settled.Phase = true, true, "settled"
	journalCompatible(t, *before[1], checkpointStateRecord{Kind: "physical", Physical: &settled}, true)
}
