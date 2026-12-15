package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// Generic tools start before the prepared handle; named tools are built from
// the prepared handle before the agent starts. Both retain the same observer.
func nativeJournalFixture(t *testing.T, generic bool, backend Backend, onEvent func(Event), delivery bool, provider Provider, limits ...*SpendingLimits) (*Orchestrator, *Collaboration, chan Work) {
	t.Helper()
	input := make(chan Work, 4)
	options := collaborationOptions{CollaborationOptions: CollaborationOptions{Work: input}, Journal: &CheckpointJournalOptions{}}
	if delivery {
		options.Delivery = &WorkDeliveryOptions{}
		options.WorkOwnership = &WorkOwnershipOptions{}
	}
	var h *Collaboration
	var bridge *CollaborationBridge
	var tools []Tool
	operation := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "ok", nil })
	var err error
	if generic {
		bridge = mustBridge(t, operation)
		tools = []Tool{bridge.Tool()}
	} else {
		h, err = newPreparedCollaboration(context.Background(), options)
		journalError(t, err, nil)
		contentTestCleanup(t, func() {}, func() error { h.Close(); return nil })
		tools, err = h.Tools("p", operation)
		journalError(t, err, nil)
	}
	teamOptions := Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: provider, Tools: tools}}, Prices: testPrices(), OnEvent: onEvent}
	if len(limits) > 0 {
		teamOptions.SpendingLimits = limits[0]
	}
	team, err := New(teamOptions)
	journalError(t, err, nil)
	contentTestCleanup(t, func() {}, team.Close)
	a, err := team.Start(context.Background(), "a")
	journalError(t, err, nil)
	if generic {
		h, err = newPreparedCollaboration(context.Background(), options)
		journalError(t, err, nil)
		contentTestCleanup(t, func() {}, func() error { h.Close(); return nil })
		journalError(t, bridge.Bind(h, "p", a), nil)
	}
	h.mu.Lock()
	err = h.startLocked()
	h.mu.Unlock()
	journalError(t, err, nil)
	journalError(t, h.Attach("p", a), nil)
	return team, h, input
}
func nativeObservations(t *testing.T, h *Collaboration) []checkpointNativeRecord {
	t.Helper()
	s, _, _ := runtimeJournalState(t, h)
	var out []checkpointNativeRecord
	for _, r := range s.Records {
		if r.Native != nil {
			out = append(out, *r.Native)
		}
	}
	return out
}
func nativeLast(t *testing.T, h *Collaboration) checkpointNativeRecord {
	t.Helper()
	rows := nativeObservations(t, h)
	journalFailIf(t, len(rows) == 0, "no native observations")
	return rows[len(rows)-1]
}

func TestCheckpointNativeOwnerPhases(t *testing.T) {
	for _, generic := range []bool{false, true} {
		for _, delivery := range []bool{false, true} {
			t.Run(strings.Join([]string{map[bool]string{false: "named", true: "generic"}[generic], map[bool]string{false: "immediate", true: "fair"}[delivery]}, "/"), func(t *testing.T) {
				started, allowStart, entered, allowReturn := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
				var startOnce, returnOnce sync.Once
				defer startOnce.Do(func() { close(allowStart) })
				defer returnOnce.Do(func() { close(allowReturn) })
				backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
					if o, _ := ctx.Value(checkpointNativeKey{}).(*checkpointNativeObserver); o != nil {
						t.Error("submission observer leaked into execution descendants")
					}
					entered <- struct{}{}
					<-allowReturn
					return Response{Text: "private result", Accounting: testAccounting()}, nil
				})
				team, h, input := nativeJournalFixture(t, generic, backend, func(e Event) {
					if e.Type == "task.started" {
						started <- struct{}{}
						<-allowStart
					}
				}, delivery, Codex)
				input <- Work{ID: "work", Assignee: "p", Goal: "private prompt"}
				journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "rejected")
				collabReceive(t, started)
				row := nativeLast(t, h)
				journalFailIf(t, row.Phase != "running" || row.Physical.InvocationKnown || row.Physical.Invoked, "grant confused with invocation", row)
				startOnce.Do(func() { close(allowStart) })
				collabReceive(t, entered)
				row = nativeLast(t, h)
				journalFailIf(t, row.Phase != "invoked" || !row.Physical.Invoked || row.Physical.Returned, row)
				team.ledger.mu.Lock()
				var unlock sync.Once
				defer unlock.Do(team.ledger.mu.Unlock)
				returnOnce.Do(func() { close(allowReturn) })
				collabEventually(t, func() bool { return nativeLast(t, h).Phase == "finalizing" })
				row = nativeLast(t, h)
				journalFailIf(t, !row.Physical.Returned || row.Physical.Settled || row.Physical.Accounting != "pending" || len(team.ledger.entries) != 0, "ledger-blocked obligation lost", row)
				unlock.Do(team.ledger.mu.Unlock)
				out := collabReceive(t, h.Outcomes())
				journalFailIf(t, out.Outcome.Err != nil, out.Outcome.Err)
				close(input)
				collabDone(t, h.Done())
				rows := nativeObservations(t, h)
				var phases []string
				for _, r := range rows {
					phases = append(phases, r.Phase)
					p := r.Physical
					journalFailIf(t, p.WorkID != "work" || p.Participant != "p" || p.AgentID != out.Outcome.Result.AgentID || (delivery && (p.AssignmentID == "" || p.Epoch != 1)) || (!delivery && (p.AssignmentID != "" || p.Epoch != 0)) || r.IntentID != rows[0].IntentID, "identity changed", r)
				}
				want := strings.Fields("intent submitting accepted queued running invoked returned finalizing accounted waited")
				journalFailIf(t, !reflect.DeepEqual(phases, want), phases)
				money := rows[len(rows)-2].Money
				journalFailIf(t, money == nil || money.TaskID != out.Outcome.Result.TaskID || !rows[len(rows)-1].Physical.Settled || len(team.Ledger().Entries()) != 1, "sole accounting owner lost", rows)
				s, _, _ := runtimeJournalState(t, h)
				journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || bytes.Contains(documentJSON(t, s), []byte("private prompt")) || bytes.Contains(documentJSON(t, s), []byte("private result")), "bounds/content contract")
				artifact, err := h.CaptureCheckpoint(context.Background())
				journalFailIf(t, artifact != nil || !errors.Is(err, ErrCheckpointUnsupported), "partial capture", err)
				d := nativeDocument(t, h)
				_, err = checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
				journalError(t, err, nil, "closed native history rejected")
				for name, mutate := range map[string]func(*checkpointStateDocument){
					"phase": func(d *checkpointStateDocument) { d.Journal.Records[3].Native.Phase = "accounted" },
					"identity": func(d *checkpointStateDocument) {
						d.Journal.Records[3].Native.Physical.AssignmentID, d.Journal.Records[3].Native.Physical.Epoch = "different", 1
					},
					"future_binding": func(d *checkpointStateDocument) {
						d.Journal.Records[1], d.Journal.Records[2] = d.Journal.Records[2], d.Journal.Records[1]
					},
					"money": func(d *checkpointStateDocument) {
						for i := range d.Journal.Records {
							if n := d.Journal.Records[i].Native; n != nil && n.Money != nil {
								n.Money.TaskID = "different"
							}
						}
					},
					"missing_money": func(d *checkpointStateDocument) { d.Journal.Records[len(d.Journal.Records)-2].Native.Money = nil },
					"payload_free": func(d *checkpointStateDocument) {
						r := &d.Journal.Records[len(d.Journal.Records)-1]
						r.Native, r.Kind = nil, "observation"
					},
					"first_payload_free": func(d *checkpointStateDocument) {
						for i := range d.Journal.Records {
							if r := &d.Journal.Records[i]; r.Native != nil {
								r.Native, r.Kind = nil, "observation"
							}
						}
					},
					"non_native_reservation": func(d *checkpointStateDocument) {},
					"unknown_field":          func(d *checkpointStateDocument) {},
				} {
					t.Run(name, func(t *testing.T) {
						copy, err := checkpointCopyData(d, 16<<20)
						journalFailIf(t, err != nil, err)
						mutate(&copy)
						nativeDocumentRecount(t, &copy)
						if name == "non_native_reservation" {
							for i, r := range copy.Journal.Reservations {
								if r.Kind == "native" {
									copy.Journal.Reservations[i].Kind = "work"
									break
								}
							}
						}
						raw := documentJSON(t, copy)
						if name == "unknown_field" {
							raw = bytes.Replace(raw, []byte(`"intentId":`), []byte(`"secret":0,"intentId":`), 1)
						}
						_, err = checkpointDecodeDocument(raw, checkpointReadLimits{})
						want := map[string]string{"future_binding": "document_native_identity", "unknown_field": "document_decode", "payload_free": "document_native_reservation", "first_payload_free": "document_native_reservation", "non_native_reservation": "document_native_reservation"}[name]
						if want == "" {
							want = "native_history"
						}
						failure, ok := err.(*checkpointError)
						journalFailIf(t, !ok || failure.Operation() != want, "corrupt native history accepted or wrong guard", err)
					})
				}
			})
		}
	}
}

// Add inert original-prefix owner identities to the runtime fixture. Production
// native producers never synthesize these rows; the work/membership owners do.
func nativeDocument(t *testing.T, h *Collaboration) checkpointStateDocument {
	t.Helper()
	s, rows, _ := runtimeJournalState(t, h)
	p := nativeObservations(t, h)[0].Physical
	participant, work, assignment := checkpointFixture("participant"), checkpointFixture("work"), checkpointFixture("assignment")
	participant.ID, work.ID, assignment.ID = "native-participant", "native-work", "native-assignment"
	participant.Participant.Participant, participant.Participant.AgentID = p.Participant, p.AgentID
	work.Work.WorkID = p.WorkID
	a := assignment.Assignment
	a.WorkID, a.AssignmentID, a.Participant, a.AgentID, a.Epoch = p.WorkID, p.AssignmentID, p.Participant, p.AgentID, p.Epoch
	seed := checkpointJournalRecord{ID: "native-identities", TransactionID: "native-identities", ReservationID: "native-identities", Owner: "work", Kind: "identities", Mutation: "logical", Disposition: "applied", Terminal: true, Changes: []checkpointJournalChange{{After: &participant}, {After: &work}}, Error: checkpointSafeError{Category: "none"}}
	if p.AssignmentID != "" {
		seed.Changes = append(seed.Changes, checkpointJournalChange{After: &assignment})
	}
	s.Records = append(s.Records[:1], append([]checkpointJournalRecord{seed}, s.Records[1:]...)...)
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint", StoreID: "store", Generation: 1, JournalFirst: 1}, OriginID: s.OriginID, CollaborationID: h.ID(), Features: checkpointDocumentFeatures(), Content: s.Options.Content, Lifecycle: *rows[2].Lifecycle, Journal: s}
	nativeDocumentRecount(t, &d)
	return d
}
func nativeDocumentRecount(t *testing.T, d *checkpointStateDocument) {
	t.Helper()
	var pos checkpointPosition
	for i := range d.Journal.Records {
		r := &d.Journal.Records[i]
		r.Before = pos
		var err error
		pos, err = checkpointJournalNext(pos, r.Mutation)
		journalError(t, err, nil)
		r.After, r.Sequence = pos, pos.JournalSequence
	}
	documentRecount(t, d)
	consumed := map[string]checkpointJournalBudget{}
	var historyBytes uint64
	for _, r := range d.Journal.Records {
		cost := checkpointJournalBudget{Entries: 1, Bytes: uint64(len(documentJSON(t, r))), History: uint64(len(r.Changes))}
		if r.Native != nil {
			cost.Physical = 1
			cost.History++
			d.Journal.Used.History++
			d.Journal.Used.Physical++
			d.Journal.ValidationUsed += historyBytes
		}
		historyBytes += cost.Bytes
		consumed[r.ReservationID], _ = checkpointBudgetAdd(consumed[r.ReservationID], cost)
	}
	d.Journal.Reservations = nil
	for id, cost := range consumed {
		kind := "native"
		if id == "native-identities" || id == d.Journal.Records[0].ReservationID {
			kind = "work"
		}
		d.Journal.Reservations = append(d.Journal.Reservations, checkpointJournalReservationRecord{ID: id, Kind: kind, Accepted: true, Consumed: cost})
	}
	sort.Slice(d.Journal.Reservations, func(i, j int) bool { return d.Journal.Reservations[i].ID < d.Journal.Reservations[j].ID })
}

func TestCheckpointNativeQueuedCancellationAccounting(t *testing.T) {
	for _, limited := range []bool{false, true} {
		t.Run(map[bool]string{false: "unknown", true: "verified-zero"}[limited], func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				if r.WorkID == "first" {
					entered <- struct{}{}
					<-release
				}
				return Response{Accounting: testAccounting()}, nil
			})
			var limits *SpendingLimits
			if limited {
				limits = &SpendingLimits{Run: &SpendingLimit{LimitUSD: 100, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: DenyUnknownCost}}
			}
			team, h, input := nativeJournalFixture(t, true, backend, nil, false, Codex, limits)
			input <- Work{ID: "first", Assignee: "p", Goal: "first"}
			collabReceive(t, h.Admissions())
			collabReceive(t, entered)
			input <- Work{ID: "cancel", Assignee: "p", Goal: "cancel"}
			collabReceive(t, h.Admissions())
			collabEventually(t, func() bool { r := nativeLast(t, h); return r.Physical.WorkID == "cancel" && r.Phase == "queued" })
			h.mu.Lock()
			h.byID["cancel"].cancel()
			h.mu.Unlock()
			out := collabReceive(t, h.Outcomes())
			journalFailIf(t, out.WorkID != "cancel" || out.State != "cancelled", out)
			var money *checkpointMoneyRecord
			for _, r := range nativeObservations(t, h) {
				if r.Physical.WorkID == "cancel" {
					journalFailIf(t, r.Physical.Invoked, "cancelled queued model ran")
					if r.Money != nil {
						money = r.Money
					}
				}
			}
			journalFailIf(t, money == nil || limited && (money.Coverage != "no_model" || money.EstimatedUSD == nil || *money.EstimatedUSD != 0) || !limited && (money.Coverage != "unknown" || money.EstimatedUSD != nil), "invented spending", money)
			journalFailIf(t, h.deliveryConfigured || h.limits != nil, "journal enabled unrelated scheduling")
			once.Do(func() { close(release) })
			collabReceive(t, h.Outcomes())
			close(input)
			collabDone(t, h.Done())
			journalFailIf(t, len(team.Ledger().Entries()) != 2, "duplicate ledger settlement")
		})
	}
}

type nativeAcceptanceGate struct {
	context.Context
	journal          *checkpointJournal
	after            uint64
	entered, release chan struct{}
	once             sync.Once
}

func (c *nativeAcceptanceGate) Done() <-chan struct{} {
	c.journal.mu.Lock()
	accepted := false
	for _, r := range c.journal.snapshot.Records {
		if r.Sequence > c.after && r.Native != nil && r.Native.Phase == "accepted" {
			accepted = true
		}
	}
	c.journal.mu.Unlock()
	if accepted {
		c.once.Do(func() { close(c.entered); <-c.release })
	}
	return c.Context.Done()
}
func TestCheckpointNativeAcceptedBeforeQueuedAndContextWrappers(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	team, h, input := nativeJournalFixture(t, true, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		entered <- struct{}{}
		<-release
		return Response{Accounting: testAccounting()}, nil
	}), nil, false, Codex)
	input <- Work{ID: "original", Assignee: "p", Goal: "first"}
	collabReceive(t, h.Admissions())
	collabReceive(t, entered)
	s, _, _ := runtimeJournalState(t, h)
	h.mu.Lock()
	w := h.byID["original"]
	ctx, cancel := context.WithCancel(w.context)
	gate := &nativeAcceptanceGate{Context: context.WithValue(ctx, struct{}{}, "wrapper"), journal: h.journal, after: s.Position.JournalSequence, entered: make(chan struct{}), release: make(chan struct{})}
	r := h.enqueueNativeIntentLocked(gate, collaborationNativeIntent{kind: "repair", assignment: w.legacyOwner, lease: w.lease, correlation: w.row.Correlation, prompt: "second"}, -1)
	h.mu.Unlock()
	var gateOnce sync.Once
	defer gateOnce.Do(func() { close(gate.release) })
	collabDone(t, gate.entered)
	row := nativeLast(t, h)
	h.mu.Lock()
	queued := r.taskID
	h.mu.Unlock()
	journalFailIf(t, row.Phase != "accepted" || !row.Physical.Accepted || row.Physical.TaskID == "" || queued != "", "accepted ambiguity lost", row, queued)
	cancel()
	gateOnce.Do(func() { close(gate.release) })
	collabDone(t, r.done)
	journalFailIf(t, r.result.TaskID != row.Physical.TaskID || r.err == nil || len(team.Ledger().Entries()) != 1, "original accepted obligation lost", r.result, r.err)
	for _, n := range nativeObservations(t, h) {
		journalFailIf(t, n.IntentID == row.IntentID && n.Physical.TaskID != "" && n.Physical.TaskID != row.Physical.TaskID, "task retargeted")
	}
	releaseOnce.Do(func() { close(release) })
	collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
}

func TestCheckpointNativeCapacityRejectsBeforeSubmission(t *testing.T) {
	for name, bounds := range map[string]CheckpointJournalOptions{"entries": {MaxEntries: 10}, "physical": {MaxPhysical: 9}, "history": {MaxHistory: 12, MaxRecordHistory: 10}, "per_record_history": {MaxRecordHistory: 9}, "bytes": {MaxBytes: 128 << 10}, "validation_immediate": {}, "validation_fair": {}} {
		t.Run(name, func(t *testing.T) {
			validation := strings.HasPrefix(name, "validation_")
			entered := make(chan struct{}, 1)
			_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				if validation && r.Prompt == "baseline" {
					entered <- struct{}{}
					<-ctx.Done()
					return Response{Accounting: testAccounting()}, ctx.Err()
				}
				t.Error("unreserved native work ran")
				return Response{}, nil
			}))
			input := make(chan Work, 1)
			options := CollaborationOptions{Work: input}
			if name == "validation_fair" {
				options.Delivery = &WorkDeliveryOptions{}
			}
			h := newRuntimeJournalTest(t, options, &bounds)
			attachTest(t, h, "p", a)
			var rejected *collaborationIntentRequest
			if validation {
				input <- Work{ID: "bounded", Assignee: "p", Goal: "baseline"}
				journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "baseline rejected")
				collabReceive(t, entered)
				// Keep the original work active, then reject a real follow-up through
				// each dispatch path after only its protected receipt still fits.
				h.mu.Lock()
				w := h.byID["bounded"]
				h.journal.mu.Lock()
				h.journal.snapshot.ValidationUsed = h.journal.snapshot.Options.MaxValidationBytes - h.journal.snapshot.ValidationReserved - checkpointTerminalValidation("native", h.journal.snapshot.Options)
				h.journal.mu.Unlock()
				rejected = h.enqueueNativeIntentLocked(w.context, collaborationNativeIntent{kind: "repair", lease: w.lease, correlation: w.row.Correlation, prompt: "rejected repair"}, -1)
				finished := rejected.finished
				h.mu.Unlock()
				journalFailIf(t, !finished, "exhausted native intent escaped dispatch rejection")
				collabDone(t, rejected.done)
				journalFailIf(t, !errors.Is(rejected.err, ErrCheckpointLimit) || rejected.checkpoint == nil, "native intent crossed exhausted validation", rejected.err)
				close(input)
			} else {
				input <- Work{ID: "bounded", Assignee: "p", Goal: "work"}
				close(input)
				collabReceive(t, h.Admissions())
				collabReceive(t, h.Outcomes())
			}
			collabDone(t, h.Done())
			entries := 0
			if validation {
				entries = 1 // Only the already running baseline owns a ledger entry.
			}
			journalFailIf(t, !errors.Is(h.Err(), ErrCheckpointLimit) || len(a.c.team.Ledger().Entries()) != entries, "capacity admitted a task", h.Err())
			s, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || s.ValidationReserved != 0, "rejected intent retained capacity", s.Reserved)
			if validation {
				var receipt checkpointNativeRecord
				for _, row := range nativeObservations(t, h) {
					if row.IntentID == rejected.checkpoint.id {
						receipt = row
					}
				}
				journalFailIf(t, receipt.Phase != "waited" || !receipt.Incomplete || receipt.Physical.Accepted || receipt.Physical.Invoked, "rejected intent lost terminal truth", receipt)
			}
		})
	}
}
func TestCheckpointNativeTerminalFailures(t *testing.T) {
	for fault, runErr := range map[string]error{"ledger": nil, "validation": nil, "cancelled": context.Canceled, "projection": nil, "record": nil} {
		t.Run(fault, func(t *testing.T) {
			accounting := testAccounting()
			if fault == "projection" {
				accounting.Model = strings.Repeat("m", 257)
			}
			if fault == "record" {
				accounting = &NativeAccounting{Provider: Claude, Models: make(map[string]json.RawMessage)}
				for i := 0; i < 2048; i++ {
					accounting.Models[strconv.Itoa(i)] = json.RawMessage(`{}`)
				}
			}
			entered, release := make(chan struct{}, 1), make(chan struct{})
			var releaseOnce, unlock sync.Once
			defer releaseOnce.Do(func() { close(release) })
			team, h, input := nativeJournalFixture(t, false, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				entered <- struct{}{}
				<-release
				return Response{Accounting: accounting}, runErr
			}), nil, true, accounting.Provider)
			input <- Work{ID: "work", Assignee: "p", Goal: "run"}
			collabReceive(t, h.Admissions())
			collabReceive(t, entered)
			if fault == "ledger" {
				journalError(t, team.ledger.Close(), nil)
			}
			team.ledger.mu.Lock()
			defer unlock.Do(team.ledger.mu.Unlock)
			if fault == "validation" || fault == "cancelled" {
				h.journal.mu.Lock()
				h.journal.snapshot.ValidationUsed = h.journal.snapshot.Options.MaxValidationBytes - h.journal.snapshot.ValidationReserved
				h.journal.mu.Unlock()
			}
			releaseOnce.Do(func() { close(release) })
			collabEventually(t, func() bool { return team.Status().Finalizing == 1 })
			s, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, nativeLast(t, h).Physical.Settled || s.Reserved == (checkpointJournalBudget{}) || (fault == "validation" || fault == "cancelled") && nativeLast(t, h).Phase != "invoked", "unsettled attempt released or fabricated history")
			unlock.Do(team.ledger.mu.Unlock)
			out := collabReceive(t, h.Outcomes())
			journalFailIf(t, out.Outcome.Err == nil, "lost accounting failure")
			close(input)
			collabDone(t, h.Done())
			s, _, _ = runtimeJournalState(t, h)
			rows, last := nativeObservations(t, h), nativeLast(t, h)
			journalFailIf(t, last.Physical.Error != checkpointClassifyError(runErr) || last.Phase != "waited" || !last.Physical.Returned || !last.Physical.Settled || last.Physical.TaskID != out.Outcome.Result.TaskID || last.LedgerRecorded != (fault != "ledger" && last.Incomplete) || s.Reserved != (checkpointJournalBudget{}) || s.ValidationReserved != 0, "physical terminal or capacity lost", last, s.Reserved)
			if fault == "ledger" {
				accounted := rows[len(rows)-2]
				journalFailIf(t, accounted.Phase != "accounted" || accounted.LedgerRecorded || accounted.Money == nil || accounted.Money.LedgerPersistence != "failed" || len(team.Ledger().Entries()) != 0, "invented ledger row", accounted)
			} else if entries := team.Ledger().Entries(); !last.Incomplete || len(entries) != 1 || entries[0].TaskID != last.Physical.TaskID || (last.Money != nil) != (fault == "validation" || fault == "cancelled") {
				t.Fatal("original accounting truth lost", last, entries)
			}
			_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{})
			failure, invalid := err.(*checkpointError)
			journalFailIf(t, fault == "ledger" && err != nil || fault != "ledger" && (!invalid || failure.Operation() != "native_incomplete"), "complete/incomplete accounting history misclassified", err)
		})
	}
}

func TestCheckpointNativeReservationOwnership(t *testing.T) {
	for _, kind := range []string{"native", "work"} {
		t.Run(kind, func(t *testing.T) {
			j := journalFixture(t, nil)
			id := journalReserveBudgets(t, j, kind, checkpointJournalBudget{2, 8192, 2, 2}, checkpointJournalBudget{1, 8192, 1, 1}, true)
			r := journalRecord(j, "intent")
			r.Owner, r.Kind, r.Mutation, r.Disposition = "controller", "native", "physical", "observed"
			r.Native = &checkpointNativeRecord{IntentID: "intent", Phase: "intent", Physical: checkpointPhysicalRecord{WorkID: "work", Participant: "p", AgentID: "agent", Owner: "controller", Kind: "native", Phase: "reserved", Acceptance: "not_accepted", Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}}
			for _, later := range []bool{false, true} {
				candidate := journalRecord(j, "payload-free")
				candidate.Terminal = true
				if kind == "work" {
					candidate = r
				}
				before, _ := journalRead(t, j)
				_, err := j.stage(id, candidate)
				failure, ok := err.(*checkpointError)
				journalFailIf(t, !ok || failure.Operation() != "native_reservation", "ownership accepted or wrong guard", kind, later, err)
				after, _ := journalRead(t, j)
				journalFailIf(t, !reflect.DeepEqual(before, after), "rejected stage changed capacity")
				if later || kind == "work" {
					break
				}
				journalAppend(t, j, id, r)
			}
		})
	}
	d, budget := documentFixture(t, 2), (checkpointJournalBudget{1, 1024, 1, 1})
	d.Journal.ValidationReserved = checkpointTerminalValidation("native", d.Journal.Options)
	d.Journal.Reservations = append(d.Journal.Reservations, checkpointJournalReservationRecord{ID: "unused-native", Kind: "native", Normal: budget, Terminal: budget, TerminalValidation: d.Journal.ValidationReserved})
	d.Journal.Reserved, _ = checkpointBudgetAdd(budget, budget)
	_, err := checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
	journalError(t, err, nil, "unused unaccepted native budget rejected")
	d.Journal.Reservations[0].Kind = "native"
	_, err = checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
	failure, ok := err.(*checkpointError)
	journalFailIf(t, !ok || failure.Operation() != "document_native_reservation", "first payload-free reservation accepted or wrong guard", err)
}
