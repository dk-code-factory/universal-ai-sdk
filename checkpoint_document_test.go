package agents

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Pure DTO fixtures deliberately use no journal owner, callbacks, backend,
// filesystem, native process or clock. Accounting is built independently.
func documentFixture(t *testing.T, n int) checkpointStateDocument {
	t.Helper()
	o, err := (checkpointJournalOptions{MaxEntries: 1024, MaxBytes: 4 << 20, MaxHistory: 2048, MaxPhysical: 1024, MaxReservations: 8, MaxRecordBytes: 16 << 10, MaxRecordHistory: 8}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint-a", StoreID: "store-a", Generation: 1, JournalFirst: 1}, OriginID: "origin-a", CollaborationID: "collaboration-a", Features: checkpointDocumentFeatures(), Content: o.Content, Lifecycle: checkpointLifecycleRecord{Intake: "open", Error: checkpointSafeError{Category: "none"}}, Journal: checkpointJournalSnapshot{OriginID: "origin-a", Options: o}}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("record-%04d", i)
		row := checkpointStateRecord{Kind: "participant", ID: id, Version: 1, Participant: &checkpointParticipantRecord{Participant: id, AgentID: "agent-" + id, Current: true}}
		if i == 0 {
			row = checkpointFixture("genesis")
			row.Genesis.MaxParticipants = 1024
			row.Genesis.MaxWork = 1024
			row.ID = id
		}
		if i == 1 {
			row = checkpointStateRecord{Kind: "lifecycle", ID: id, Version: 1, Lifecycle: &d.Lifecycle}
		}
		before := checkpointPosition{Revision: uint64(i), JournalSequence: uint64(i)}
		after := checkpointPosition{Revision: uint64(i + 1), JournalSequence: uint64(i + 1)}
		r := checkpointJournalRecord{ID: id, TransactionID: "transaction-" + id, ReservationID: "accepted-action", Sequence: uint64(i + 1), Owner: "work", Kind: "observation", Mutation: "logical", Disposition: "applied", Terminal: i == n-1, Before: before, After: after, Changes: []checkpointJournalChange{{After: &row}}, Error: checkpointSafeError{Category: "none"}}
		d.Journal.Records = append(d.Journal.Records, r)
	}
	documentRecount(t, &d)
	return d
}

func TestCheckpointDocumentReadsLegacyCountReservation(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 3)
	o := d.Journal.Options
	r := checkpointJournalReservationRecord{ID: "legacy-count", Kind: "limit_claim", Normal: checkpointJournalBudget{Entries: 2, Bytes: 2 * o.MaxRecordBytes, History: 2}, Terminal: checkpointJournalBudget{Entries: 1, Bytes: o.MaxRecordBytes, History: 1}, TerminalValidation: 3*o.MaxBytes + o.MaxRecordBytes}
	d.Journal.Reservations = append(d.Journal.Reservations, r)
	d.Journal.Reserved, _ = checkpointBudgetAdd(r.Normal, r.Terminal)
	d.Journal.ValidationReserved = r.TerminalValidation
	_, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
	journalError(t, err, nil)
}
func documentJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func documentRecount(t *testing.T, d *checkpointStateDocument) {
	t.Helper()
	d.Records = nil
	d.Journal.Used = checkpointJournalBudget{}
	d.Journal.ValidationUsed = 0
	var rowsBytes uint64
	for _, r := range d.Journal.Records {
		beforeBytes := rowsBytes
		for _, change := range r.Changes {
			replaced := false
			for i, row := range d.Records {
				if row.Kind == change.After.Kind && row.ID == change.After.ID {
					d.Records[i] = *change.After
					replaced = true
					break
				}
			}
			if !replaced {
				d.Records = append(d.Records, *change.After)
			}
		}
		rowsBytes = 0
		for _, row := range d.Records {
			rowsBytes += uint64(len(documentJSON(t, row)))
		}
		cost := checkpointJournalBudget{Entries: 1, Bytes: uint64(len(documentJSON(t, r))), History: uint64(len(r.Changes))}
		for _, c := range r.Changes {
			if c.After.Physical != nil {
				cost.Physical++
			}
		}
		var ok bool
		d.Journal.Used, ok = checkpointBudgetAdd(d.Journal.Used, cost)
		if !ok {
			t.Fatal("fixture overflow")
		}
		d.Journal.ValidationUsed += cost.Bytes + beforeBytes + rowsBytes
		d.Position = r.After
	}
	d.Journal.Position = d.Position
	d.Journal.Reservations = []checkpointJournalReservationRecord{{ID: "accepted-action", Kind: "work", Accepted: true, Consumed: d.Journal.Used}}
}
func documentHeader(d checkpointStateDocument) checkpointHeader {
	v := d.Identity
	return checkpointHeader{CheckpointID: v.CheckpointID, StoreID: v.StoreID, CollaborationID: d.CollaborationID, Generation: v.Generation, ParentGeneration: v.ParentGeneration, ParentPayloadDigest: v.ParentPayloadDigest, ParentArtifactDigest: v.ParentArtifactDigest, JournalFirst: v.JournalFirst, Position: d.Position, RequiredFeatures: d.Features, Content: d.Content.Policy}
}
func documentCodec(t *testing.T, l checkpointReadLimits) *checkpointCodec {
	t.Helper()
	c, err := newCheckpointDocumentCodec(l)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func documentResign(t *testing.T, e checkpointEnvelope) []byte {
	t.Helper()
	e.Header.PayloadBytes = uint64(len(e.Payload))
	e.Header.PayloadDigest = checkpointDigest(e.Payload)
	for i := 0; i < 20; i++ {
		n := uint64(len(documentJSON(t, e)) + 1)
		if n == e.Header.ArtifactBytes {
			break
		}
		e.Header.ArtifactBytes = n
	}
	e.Integrity = checkpointDigest(checkpointInner(e))
	return append(documentJSON(t, e), '\n')
}
func TestCheckpointDocumentProductionRoundTripAndBinding(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 4)
	c := documentCodec(t, checkpointReadLimits{})
	candidate, err := c.encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := c.decode(bytes.NewReader(candidate.bytes))
	if err != nil || !bytes.Equal(decoded.bytes, candidate.bytes) {
		t.Fatal(err)
	}
	got, err := checkpointDecodeDocument(decoded.envelope.Payload, c.limits)
	if err != nil || !reflect.DeepEqual(got, d) {
		t.Fatal(err)
	}
	if candidate.envelope.Header.Records != uint64(len(d.Records)+len(d.Journal.Records)) {
		t.Fatal("count")
	}
	mutations := map[string]func(*checkpointHeader){
		"checkpoint": func(h *checkpointHeader) { h.CheckpointID = "checkpoint-b" }, "store": func(h *checkpointHeader) { h.StoreID = "store-b" }, "collaboration": func(h *checkpointHeader) { h.CollaborationID = "collaboration-b" },
		"revision": func(h *checkpointHeader) { h.Position.Revision++ }, "physical": func(h *checkpointHeader) { h.Position.PhysicalVersion++ }, "sequence": func(h *checkpointHeader) { h.Position.JournalSequence++ },
		"first": func(h *checkpointHeader) { h.JournalFirst++ }, "features": func(h *checkpointHeader) { h.RequiredFeatures = append(h.RequiredFeatures, "zzz") }, "content": func(h *checkpointHeader) { h.Content.Categories = []string{"reports"} },
		"lineage": func(h *checkpointHeader) {
			h.Generation = 2
			h.ParentGeneration = 1
			h.ParentPayloadDigest = strings.Repeat("a", 64)
			h.ParentArtifactDigest = strings.Repeat("b", 64)
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			e := candidate.envelope
			e.Header = copyCheckpointHeader(e.Header)
			mutate(&e.Header)
			if _, err := c.decode(bytes.NewReader(documentResign(t, e))); err == nil {
				t.Fatal("rehashed header mismatch accepted")
			}
			if _, err := c.encode(e.Header, documentJSON(t, d)); err == nil {
				t.Fatal("encode mismatch accepted")
			}
		})
	}
	// Bind each parent component against an otherwise valid non-genesis payload.
	d.Identity.Generation = 2
	d.Identity.ParentGeneration = 1
	d.Identity.ParentPayloadDigest = strings.Repeat("a", 64)
	d.Identity.ParentArtifactDigest = strings.Repeat("b", 64)
	candidate, err = c.encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"payload", "artifact"} {
		e := candidate.envelope
		if field == "payload" {
			e.Header.ParentPayloadDigest = strings.Repeat("c", 64)
		} else {
			e.Header.ParentArtifactDigest = strings.Repeat("c", 64)
		}
		if _, err := c.decode(bytes.NewReader(documentResign(t, e))); err == nil {
			t.Fatal(field)
		}
	}
}
func TestCheckpointDocumentStrictSchemaAndCorruption(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 3)
	raw := documentJSON(t, d)
	c := documentCodec(t, checkpointReadLimits{})
	for name, edit := range map[string]func([]byte) []byte{
		"unknown":   func(b []byte) []byte { return append([]byte(`{"nativeSecret":"private",`), b[1:]...) },
		"case":      func(b []byte) []byte { return bytes.Replace(b, []byte(`"schema"`), []byte(`"Schema"`), 1) },
		"duplicate": func(b []byte) []byte { return append([]byte(`{"schema":1,`), b[1:]...) },
		"trailing":  func(b []byte) []byte { return append(b, []byte(` {}`)...) }, "truncated": func(b []byte) []byte { return b[:len(b)-1] },
		"unknown-owner": func(b []byte) []byte {
			return bytes.Replace(b, []byte(`"kind":"participant"`), []byte(`"kind":"native_secret"`), 1)
		},
		"null": func(b []byte) []byte { return []byte(`null`) },
	} {
		t.Run(name, func(t *testing.T) {
			_, err := checkpointDecodeDocument(edit(append([]byte(nil), raw...)), checkpointReadLimits{})
			if err == nil || strings.Contains(err.Error(), "private") {
				t.Fatal(err)
			}
		})
	}
	candidate, err := c.encode(documentHeader(d), raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{candidate.bytes[:len(candidate.bytes)-2], append(append([]byte(nil), candidate.bytes...), 0)} {
		if _, err := c.decode(bytes.NewReader(b)); err == nil {
			t.Fatal("corruption accepted")
		}
	}
	for name, edit := range map[string]func(*checkpointStateDocument){"version": func(d *checkpointStateDocument) { d.Schema = 2 }, "feature": func(d *checkpointStateDocument) { d.Features = []string{"whole_history_v1"} }, "origin": func(d *checkpointStateDocument) { d.OriginID = "other" }, "genesis": func(d *checkpointStateDocument) {
		d.Journal.Records[0].Changes[0].After.Genesis.CollaborationID = "other"
		documentRecount(t, d)
	}, "lifecycle": func(d *checkpointStateDocument) { d.Lifecycle.Done = true }} {
		t.Run(name, func(t *testing.T) {
			d := documentFixture(t, 3)
			edit(&d)
			if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); err == nil {
				t.Fatal("invalid document")
			}
		})
	}
}
func TestCheckpointDocumentHistoricalPrefixesAndTerminalRewrites(t *testing.T) {
	t.Parallel()
	// The final group is valid after its participant appears, but its original
	// historical cut is not. Matching final snapshots must not conceal that.
	d := documentFixture(t, 4)
	d.Journal.Records[2].Changes[0].After = &checkpointStateRecord{Kind: "group", ID: "group-a", Version: 1, Group: &checkpointGroupRecord{Name: "group-a", Participants: []string{"record-0003"}}}
	documentRecount(t, &d)
	if err := checkpointValidateRecordCut(d.Records, d.Content, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err == nil {
		t.Fatal("historical foreign key accepted")
	}
	d = documentFixture(t, 3)
	d.Journal.Records[1].References = []checkpointReference{{Kind: "participant", ID: "record-0002", Version: 1}}
	documentRecount(t, &d)
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err == nil {
		t.Fatal("future reference accepted")
	}
	d = documentFixture(t, 3)
	d.Journal.Records[2].References = []checkpointReference{{Kind: "genesis", ID: "record-0000", Version: 1}}
	documentRecount(t, &d)
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	// Rewrite an immutable genesis through a syntactically valid successor while
	// keeping both the final snapshot and byte accounting consistent.
	d = documentFixture(t, 3)
	before := *d.Journal.Records[0].Changes[0].After
	after := before
	v := *before.Genesis
	v.MaxWork++
	after.Genesis = &v
	after.Version++
	d.Journal.Records[2].Changes = []checkpointJournalChange{{Before: &before, After: &after}}
	documentRecount(t, &d)
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err == nil {
		t.Fatal("terminal rewrite accepted")
	}
	for name, edit := range map[string]func(*checkpointStateDocument){
		"gap": func(d *checkpointStateDocument) { d.Journal.Records[1].Sequence++ }, "before": func(d *checkpointStateDocument) { d.Journal.Records[1].Before.Revision++ }, "after": func(d *checkpointStateDocument) { d.Journal.Records[1].After.PhysicalVersion++ },
		"duplicate-record": func(d *checkpointStateDocument) { d.Journal.Records[1].ID = d.Journal.Records[0].ID }, "duplicate-transaction": func(d *checkpointStateDocument) {
			d.Journal.Records[1].TransactionID = d.Journal.Records[0].TransactionID
		},
		"post-terminal": func(d *checkpointStateDocument) { d.Journal.Records[0].Terminal = true }, "audit-change": func(d *checkpointStateDocument) { d.Journal.Records[1].Mutation = "audit" },
		"cut-mismatch": func(d *checkpointStateDocument) { d.Records[2].Version++ },
	} {
		t.Run(name, func(t *testing.T) {
			d := documentFixture(t, 3)
			edit(&d)
			if name == "post-terminal" {
				documentRecount(t, &d)
			}
			err := checkpointValidateDocument(d, checkpointReadLimits{})
			var failure *checkpointError
			if err == nil || name == "post-terminal" && (!errors.As(err, &failure) || failure.Operation() != "document_journal_record") {
				t.Fatal("history accepted or wrong rejection", err)
			}
		})
	}
}
func TestCheckpointDocumentSnapshotAccountingAndBounds(t *testing.T) {
	t.Parallel()
	edits := map[string]func(*checkpointStateDocument){
		"used": func(d *checkpointStateDocument) { d.Journal.Used.Bytes++ }, "validation": func(d *checkpointStateDocument) { d.Journal.ValidationUsed-- }, "reserved": func(d *checkpointStateDocument) { d.Journal.Reserved.Entries++ }, "validation-reserved": func(d *checkpointStateDocument) { d.Journal.ValidationReserved++ },
		"missing": func(d *checkpointStateDocument) { d.Journal.Reservations = nil }, "consumed": func(d *checkpointStateDocument) { d.Journal.Reservations[0].Consumed.History++ }, "unaccepted": func(d *checkpointStateDocument) { d.Journal.Reservations[0].Accepted = false }, "cancelled": func(d *checkpointStateDocument) { d.Journal.Reservations[0].Cancelled = true }, "terminal-budget": func(d *checkpointStateDocument) { d.Journal.Reservations[0].Terminal.Bytes = 1 },
		"entry-limit": func(d *checkpointStateDocument) { d.Journal.Options.MaxEntries = 2 }, "record-bytes": func(d *checkpointStateDocument) {
			d.Journal.Options.MaxRecordBytes = 1024
			d.Journal.Records[2].Owner = strings.Repeat("x", 256)
		}, "history-limit": func(d *checkpointStateDocument) {
			d.Journal.Options.MaxHistory = 2
			d.Journal.Options.MaxRecordHistory = 2
		},
	}
	for name, edit := range edits {
		t.Run(name, func(t *testing.T) {
			d := documentFixture(t, 3)
			edit(&d)
			if err := checkpointValidateDocument(d, checkpointReadLimits{}); err == nil {
				t.Fatal("snapshot accepted")
			}
		})
	}
	d := documentFixture(t, 3)
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{MaxRecords: 5}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{MaxValidationBytes: d.Journal.ValidationUsed - 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{MaxBytes: 1024, MaxStringBytes: 1024}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{MaxValidationBytes: d.Journal.ValidationUsed}); err != nil {
		t.Fatal(err)
	}
	d.Journal.Options.MaxValidationBytes = d.Journal.ValidationUsed - 1
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
}
func TestCheckpointDocumentPure500RecordHistory(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 500)
	if len(d.Journal.Records) != 500 || len(d.Records) != 500 {
		t.Fatal("fixture size")
	}
	raw := documentJSON(t, d)
	got, err := checkpointDecodeDocument(raw, checkpointReadLimits{})
	if err != nil || !reflect.DeepEqual(got, d) {
		t.Fatal(err)
	}
	if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{MaxValidationBytes: d.Journal.ValidationUsed - 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
}

func TestCheckpointDocumentRealJournalSnapshots(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	accepted := journalReserve(t, j, true)
	roots := []checkpointJournalChange{{After: func() *checkpointStateRecord { r := checkpointFixture("genesis"); r.ID = "genesis"; return &r }()}, {After: func() *checkpointStateRecord { r := checkpointFixture("lifecycle"); r.ID = "lifecycle"; return &r }()}}
	journalAppend(t, j, accepted, journalRecord(j, "roots", roots...))
	journalReserve(t, j, false)
	snapshot, rows := journalRead(t, j)
	d := documentFixture(t, 2)
	d.Journal = snapshot
	d.Records = rows
	d.Position = snapshot.Position
	d.Content = snapshot.Options.Content
	c := documentCodec(t, checkpointReadLimits{})
	candidate, err := c.encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.decode(bytes.NewReader(candidate.bytes)); err != nil {
		t.Fatal(err)
	}
	got, err := checkpointDecodeDocument(candidate.envelope.Payload, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	got.Records[0].Genesis.OriginID = "changed"
	got.Journal.Records[0].Changes[0].After.Genesis.OriginID = "changed-history"
	again, err := checkpointDecodeDocument(candidate.envelope.Payload, checkpointReadLimits{})
	if err != nil || again.OriginID != "origin-a" || again.Records[0].Genesis.OriginID != "origin-a" {
		t.Fatal("decoded ownership", err)
	}
	normal := d.Journal.Reservations[0].Normal
	d.Journal.Reservations[0].Normal, d.Journal.Reserved = checkpointJournalBudget{}, checkpointBudgetSubtract(d.Journal.Reserved, normal)
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); err != nil {
		t.Fatal("accepted spent normal budget", err)
	}
	d.Journal.Reservations[0].Normal = normal
	d.Journal.Reserved, _ = checkpointBudgetAdd(d.Journal.Reserved, normal)
	normal, reserved := d.Journal.Reservations[1].Normal, d.Journal.Reserved
	for _, missing := range []checkpointJournalBudget{{Entries: normal.Entries}, {Bytes: normal.Bytes}} {
		d.Journal.Reservations[1].Normal = checkpointBudgetSubtract(normal, missing)
		d.Journal.Reserved = checkpointBudgetSubtract(reserved, missing)
		for _, accepted := range []bool{true, false} {
			d.Journal.Reservations[1].Accepted = accepted
			_, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
			var failure *checkpointError
			if !errors.As(err, &failure) || failure.Operation() != "document_reservation" {
				t.Errorf("unused normal budget accepted or wrong rejection (accepted=%t): %v", accepted, err)
			}
		}
	}
	d.Journal.Reservations[1].Normal, d.Journal.Reserved = normal, reserved
	d.Journal.Reservations[1].TerminalValidation--
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err == nil {
		t.Fatal("terminal validation protection missing")
	}
}
func TestCheckpointDocumentContentPolicyIsExplicitAndInert(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 3)
	work := checkpointFixture("work")
	d.Journal.Records[2].Changes[0].After = &work
	documentRecount(t, &d)
	c := documentCodec(t, checkpointReadLimits{})
	if _, err := c.encode(documentHeader(d), documentJSON(t, d)); err != nil {
		t.Fatal(err)
	}
	content := "never_execute_or_persist_without_opt_in"
	work.Work.Goal = checkpointContentValue{Category: "work_messages", State: "included", Text: &content}
	documentRecount(t, &d)
	if _, err := c.encode(documentHeader(d), documentJSON(t, d)); err == nil || strings.Contains(err.Error(), "never_execute") {
		t.Fatal(err)
	}
}

func TestCheckpointDocumentTerminalWorkOutcomeFrozen(t *testing.T) {
	t.Parallel()
	for _, rewrite := range []bool{false, true} {
		d := documentFixture(t, 4)
		before := checkpointFixture("work")
		before.ID = "completed-work"
		before.Work.State = "completed"
		before.Work.TerminalID = "terminal-original"
		before.Work.TerminalRevision = 1
		before.Work.Publication = "pending"
		after := before
		v := *before.Work
		after.Work = &v
		after.Version = 2
		after.Work.Settled = true
		after.Work.Publication = "published"
		if rewrite {
			after.Work.State = "failed"
			after.Work.TerminalID = "terminal-rewritten"
		}
		d.Journal.Records[2].Changes = []checkpointJournalChange{{After: &before}}
		d.Journal.Records[3].Changes = []checkpointJournalChange{{Before: &before, After: &after}}
		documentRecount(t, &d)
		if err := checkpointValidateRecordCut(d.Records, d.Content, checkpointReadLimits{}); err != nil {
			t.Fatal(err)
		}
		err := checkpointValidateDocument(d, checkpointReadLimits{})
		if (err != nil) != rewrite {
			t.Fatal(rewrite, err)
		}
	}
}

func TestCheckpointDocumentJournalBoundsRemainIndependent(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"batch", "tiny", "text", "depth", "collections"} {
		t.Run(kind, func(t *testing.T) {
			o := checkpointJournalOptions{MaxEntries: 2, MaxBytes: 1 << 20, MaxHistory: 8, MaxPhysical: 1, MaxReservations: 1, MaxRecordBytes: 512 << 10, MaxRecordHistory: 2, MaxValidationBytes: 1 << 24}
			limits := checkpointReadLimits{MaxStringBytes: 128 << 10, MaxDepth: 256}
			if kind == "tiny" {
				o.MaxBytes = 2048
				o.MaxRecordBytes = 2048
			}
			if kind == "text" || kind == "depth" {
				o.Content.Policy.Categories = []string{"work_messages"}
				o.Content.WorkMessages = checkpointContentBounds{MaxBytes: 128 << 10, MaxDepth: 64, MaxFields: 256}
				if kind == "depth" {
					o.Content.Policy.Categories = []string{"reports"}
					o.Content.Reports = o.Content.WorkMessages
				}
			}
			j, err := newCheckpointJournal("origin-a", o)
			if err != nil {
				t.Fatal(err)
			}
			genesis, lifecycle := checkpointFixture("genesis"), checkpointFixture("lifecycle")
			rows := []checkpointStateRecord{genesis, lifecycle}
			if kind == "batch" || kind == "collections" {
				p := checkpointFixture("participant")
				p.Participant.Operations = []string{"read", "write", "execute"}
				rows = append(rows, p)
			}
			if kind == "text" || kind == "depth" {
				w := checkpointFixture("work")
				if kind == "text" {
					text := strings.Repeat("x", 70<<10)
					w.Work.Goal = checkpointContentValue{Category: "work_messages", State: "included", Text: &text}
				} else {
					w = checkpointFixture("profile")
					text := ""
					w.Profile.Value = checkpointContentValue{Category: "reports", State: "included", Text: &text, Structured: json.RawMessage(strings.Repeat("[", 64) + "0" + strings.Repeat("]", 64))}
				}
				rows = append(rows, w)
			}
			id, err := j.reserve("genesis", checkpointJournalBudget{Entries: 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: o.MaxBytes - 1, History: uint64(len(rows))})
			if err != nil {
				t.Fatal(err)
			}
			if err := j.accept(id); err != nil {
				t.Fatal(err)
			}
			changes := make([]checkpointJournalChange, len(rows))
			for i := range rows {
				changes[i].After = &rows[i]
			}
			record := journalRecord(j, "atomic-roots", changes...)
			record.Terminal = true
			journalAppend(t, j, id, record)
			snapshot, cut := journalRead(t, j)
			d := documentFixture(t, 2)
			d.Content = snapshot.Options.Content
			d.Journal = snapshot
			d.Records = cut
			d.Position = snapshot.Position
			c := documentCodec(t, limits)
			candidate, err := c.encode(documentHeader(d), documentJSON(t, d))
			if err != nil {
				t.Fatal("admitted journal rejected", err)
			}
			if _, err := c.decode(bytes.NewReader(candidate.bytes)); err != nil {
				t.Fatal(err)
			}
			if kind == "text" || kind == "depth" {
				if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); err == nil {
					t.Fatal("caller lexical limit ignored")
				}
			}
		})
	}
}

func TestCheckpointDocumentOutstandingTerminalHistory(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, func(o *checkpointJournalOptions) { o.MaxRecordHistory = 4 })
	roots := journalReserve(t, j, true)
	g, l := checkpointFixture("genesis"), checkpointFixture("lifecycle")
	r := journalRecord(j, "roots", checkpointJournalChange{After: &g}, checkpointJournalChange{After: &l})
	r.Terminal = true
	journalAppend(t, j, roots, r)
	// Both accepted and provisional reservations hold their complete allowance.
	for _, accepted := range []bool{true, false} {
		entries := uint64(1)
		if !accepted {
			entries = 2
		}
		journalReserveBudgets(t, j, "work", checkpointJournalBudget{1, 1024, 1, 0}, checkpointJournalBudget{entries, 1024, 1, 0}, accepted)
	}
	s, rows := journalRead(t, j)
	d := documentFixture(t, 2)
	d.Journal, d.Records, d.Position, d.Content = s, rows, s.Position, s.Options.Content
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []uint64{3, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			d.Journal.Options.MaxRecordHistory = limit
			if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); !errors.Is(err, errCheckpointLimit) {
				t.Fatalf("row plus outstanding allowance accepted at limit %d: %v", limit, err)
			}
		})
	}
}

func TestCheckpointDocumentHistoricalTerminalHistory(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 7)
	d.Journal.Options.MaxRecordHistory = 4
	before := *d.Journal.Records[1].Changes[0].After
	after := before
	after.Version = 2
	lifecycle := *before.Lifecycle
	lifecycle.Intake = "closed"
	after.Lifecycle = &lifecycle
	d.Lifecycle = lifecycle
	for i := range d.Journal.Records {
		r := &d.Journal.Records[i]
		r.Terminal = false
		if i < 2 {
			r.ReservationID = "roots"
			r.Terminal = i == 1
			continue
		}
		r.ReservationID = "action-a"
		if i == 3 || i == 6 {
			r.ReservationID = "action-b"
		}
		r.Changes = nil
		r.Terminal = i >= 5
		if i == 4 {
			r.Changes = []checkpointJournalChange{{Before: &before, After: &after}}
		}
	}
	documentRecount(t, &d)
	d.Journal.Reservations = nil
	for _, id := range []string{"action-a", "action-b", "roots"} {
		var consumed checkpointJournalBudget
		for _, r := range d.Journal.Records {
			if r.ReservationID == id {
				cost := checkpointJournalBudget{Entries: 1, Bytes: uint64(len(documentJSON(t, r))), History: uint64(len(r.Changes))}
				consumed, _ = checkpointBudgetAdd(consumed, cost)
			}
		}
		d.Journal.Reservations = append(d.Journal.Reservations, checkpointJournalReservationRecord{ID: id, Kind: "work", Accepted: true, Consumed: consumed})
	}
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	// Both actions were observed before the update and finish after it. Even
	// their minimum one-slot allowances cannot coexist with version 2 at L=3.
	d.Journal.Options.MaxRecordHistory = 3
	if _, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("historical terminal allowances ignored", err)
	}
}

func TestCheckpointDocumentAdmittedHistoricalProfile(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, nil)
	id := journalReserve(t, j, true)
	g, l, w, profile := checkpointFixture("genesis"), checkpointFixture("lifecycle"), checkpointFixture("work"), checkpointFixture("profile")
	profile.ID, profile.Profile.Phase = "historical-profile", "pending"
	profile.Profile.SourceIDs = []checkpointReference{{"work", w.ID, 1}}
	journalAppend(t, j, id, journalRecord(j, "admit", checkpointJournalChange{After: &g}, checkpointJournalChange{After: &l}, checkpointJournalChange{After: &w}, checkpointJournalChange{After: &profile}))
	before, err := checkpointCopyData(w, 8192)
	if err != nil {
		t.Fatal(err)
	}
	w.Version++
	w.Work.State, w.Work.TerminalID, w.Work.TerminalRevision, w.Work.Publication = "failed", "terminal-a", 1, "pending"
	journalAppend(t, j, id, journalRecord(j, "work-terminal", checkpointJournalChange{Before: &before, After: &w}))
	finish := journalRecord(j, "finish")
	finish.Terminal = true
	journalAppend(t, j, id, finish)
	snapshot, rows := journalRead(t, j)
	d := documentFixture(t, 2)
	d.Journal, d.Records, d.Position, d.Content = snapshot, rows, snapshot.Position, snapshot.Options.Content
	if err := checkpointValidateRecordCut(rows, d.Content, checkpointReadLimits{}); err == nil {
		t.Fatal("strict standalone cut accepted old source")
	}
	raw := documentJSON(t, d)
	t.Run("roundtrip", func(t *testing.T) {
		c := documentCodec(t, checkpointReadLimits{})
		candidate, err := c.encode(documentHeader(d), raw)
		if err != nil {
			t.Fatal("admitted profile blocked terminal history", err)
		}
		if _, err := c.decode(bytes.NewReader(candidate.bytes)); err != nil {
			t.Fatal(err)
		}
	})
	for _, kind := range []string{"new", "changed", "unknown", "readset"} {
		t.Run(kind, func(t *testing.T) {
			var bad checkpointStateDocument
			if err := json.Unmarshal(raw, &bad); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "new":
				decision := checkpointFixture("decision")
				decision.Decision.RootID = decision.Decision.RequestID
				decision.Decision.EffectIDs = []checkpointReference{{"work", w.ID, 1}}
				bad.Journal.Records[1].Changes = append(bad.Journal.Records[1].Changes, checkpointJournalChange{After: &decision})
			case "changed":
				old := bad.Journal.Records[0].Changes[3].After
				changed, err := checkpointCopyData(*old, 8192)
				if err != nil {
					t.Fatal(err)
				}
				changed.Version++
				bad.Journal.Records[1].Changes = append(bad.Journal.Records[1].Changes, checkpointJournalChange{Before: old, After: &changed})
			case "unknown":
				bad.Journal.Records[0].Changes[3].After.Profile.SourceIDs[0].Version = 999
			case "readset":
				bad.Journal.Records[2].References = []checkpointReference{{"work", w.ID, 1}}
			}
			for i := range bad.Journal.Records {
				bad.Journal.Records[i].ReservationID = "accepted-action"
			}
			documentRecount(t, &bad)
			_, err := checkpointDecodeDocument(documentJSON(t, bad), checkpointReadLimits{})
			want := "graph_reference"
			if kind == "readset" {
				want = "document_historical_reference"
			}
			var failure *checkpointError
			if !errors.Is(err, errCheckpointInvalid) || !errors.As(err, &failure) || failure.Operation() != want {
				t.Fatal("historical reference failed at wrong guard", want, err)
			}
			t.Log(kind, failure.Operation())
		})
	}
}
