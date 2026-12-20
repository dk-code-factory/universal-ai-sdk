package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func supervisorJournalFixture(t *testing.T, options SupervisorOptions, adjust func(*CollaborationOptions), extras ...func(*supervisorFixture, *Options, *SupervisorOptions)) *supervisorFixture {
	return newSupervisorJournalFixture(t, 2, options, adjust, &CheckpointJournalOptions{MaxValidationBytes: 4 << 30}, extras...)
}
func supervisorFacts(t *testing.T, h *Collaboration) []checkpointSupervisorRecord {
	t.Helper()
	snapshot, _ := journalRead(t, h.journal)
	var out []checkpointSupervisorRecord
	for _, r := range snapshot.Records {
		if r.Supervisor != nil {
			out = append(out, *r.Supervisor)
		}
	}
	return out
}
func supervisorReleased(t *testing.T, snapshot checkpointJournalSnapshot) {
	t.Helper()
	for _, r := range snapshot.Reservations {
		journalFailIf(t, r.Kind == "supervisor" && r.Normal.Entries+r.Terminal.Entries+r.TerminalValidation != 0, "supervisor reservation retained", r)
	}
}
func TestCheckpointSupervisorRepairAndOriginalNative(t *testing.T) {
	t.Parallel()
	f := supervisorJournalFixture(t, SupervisorOptions{}, nil)
	source := f.start(t, "repair")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	before := supervisorFacts(t, f.h)
	journalFailIf(t, len(before) != 2 || before[1].Phase != "turn" || before[1].SchedulingDone, "held native prematurely finished", before)
	call.reply <- supervisorTestReply{response: Response{Structured: []byte(`{"private malformed"`), Accounting: testAccounting()}}
	next := collabReceive(t, f.calls)
	journalFailIf(t, next.request.Repair != 1, "missing original repair")
	supervisorSend(next, supervisorReplyFor(next, "reject"))
	result := collabReceive(t, f.h.SupervisorResults())
	journalFailIf(t, result.Err != nil || result.Decision == nil || !result.Decision.Applied || len(result.Turns) != 2, result)
	facts := supervisorFacts(t, f.h)
	var phases []string
	for _, fact := range facts {
		phases = append(phases, fact.Phase)
	}
	journalFailIf(t, !reflect.DeepEqual(phases, []string{"admitted", "turn", "returned", "repair", "turn", "returned", "proposal", "decision", "finished"}), phases)
	snapshot, _ := journalRead(t, f.h.journal)
	var natives int
	for i, r := range snapshot.Records {
		if s := r.Supervisor; s != nil && s.Phase == "decision" {
			journalError(t, checkpointValidateSupervisor(r, snapshot.Records[:i], 128), nil)
			for _, mode := range []string{"unapplied", "error", "state"} {
				copy, forged := r, *s
				if mode == "unapplied" {
					forged.Applied = false
				} else if mode == "state" {
					forged.State = "pending"
				} else {
					forged.Error = checkpointSafeError{Category: "ownership_conflict"}
				}
				copy.Supervisor, copy.Error = &forged, forged.Error
				journalError(t, checkpointValidateSupervisor(copy, snapshot.Records[:i], 128), ErrCheckpointInvalid, mode)
			}
		}
		if s := r.Supervisor; s != nil && (s.Phase == "proposal" || s.Phase == "finished") {
			forged := *s
			if s.Phase == "proposal" {
				forged.Applied = true
			} else {
				forged.StatusPending = true
			}
			copy := r
			copy.Supervisor = &forged
			copy.Terminal = forged.SchedulingDone && !forged.StatusPending
			journalError(t, checkpointValidateSupervisor(copy, snapshot.Records[:i], 128), ErrCheckpointInvalid, "fabricated commitment or pending policy")
		}
		if n := r.Native; n != nil && n.SupervisorRequestID == result.RequestID {
			journalError(t, checkpointValidateNative(r, snapshot.Records[:i], snapshot.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), nil)
			journalFailIf(t, n.Supervisor == nil, "original supervisor role missing")
			for _, mode := range []string{"missing-role", "role", "epoch"} {
				forged, role := *n, *n.Supervisor
				forged.Supervisor = &role
				switch mode {
				case "missing-role":
					forged.Supervisor = nil
				case "role":
					role.AssignmentID = "other-role"
				case "epoch":
					role.Epoch++
				}
				journalFailIf(t, checkpointSupervisorNative(&forged, snapshot.Records[:i]), "fabricated native role accepted", mode)
			}
			if n.Phase == "waited" {
				natives++
				journalFailIf(t, n.Outcome == nil || n.Outcome.AccountingTaskID != n.Physical.TaskID || n.Outcome.AccountingRunID == "", "original accounting lost", n)
			}
		}
	}
	journalFailIf(t, natives != 2, "repair created wrong native ownership", natives)
	supervisorReleased(t, snapshot)
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalError(t, err, nil)
	raw, _ := json.Marshal(snapshot)
	journalFailIf(t, strings.Contains(string(raw), "private malformed"), "content-off leaked response")
}
func TestCheckpointSupervisorHeldStatusKeepsOriginalRole(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	defer close(release)
	f := supervisorJournalFixture(t, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: func(_ context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			entered <- struct{}{}
			<-release
			return WorkStatusDecision{Revision: s.Revision}, nil
		}}
	})
	f.assigned <- AssignedWork{ID: "status", Goal: "aggregate", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
	journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "not admitted")
	source := collabReceive(t, f.sessions)
	defer finishPeerSession(source)
	peerPropose(t, source, "proposal", "b")
	call := collabReceive(t, f.calls)
	reply := supervisorReplyFor(call, "reject")
	reply.Status = &SupervisorStatusSuggestion{Key: "judgment", Kind: "completion", Content: "private suggestion", Revision: call.request.Status.Revision}
	supervisorSend(call, reply)
	collabReceive(t, entered)
	result := collabReceive(t, f.h.SupervisorResults())
	journalFailIf(t, result.Status == nil || result.Status.State != "pending", result)
	facts := supervisorFacts(t, f.h)
	last := facts[len(facts)-1]
	journalFailIf(t, last.Phase != "finished" || !last.SchedulingDone || !last.StatusPending || last.StatusReportID == "", "held status collapsed", facts)
	snapshot, _ := journalRead(t, f.h.journal)
	var claimed *checkpointStatusPolicyRecord
	for i, r := range snapshot.Records {
		if r.StatusPolicy != nil && r.StatusPolicy.Report.Supervisor {
			claimed = r.StatusPolicy
			journalFailIf(t, !checkpointSupervisorStatus(claimed, snapshot.Records[:i]) && claimed.Phase == "claimed", "bad original role")
		}
	}
	journalFailIf(t, claimed == nil || claimed.Report.AssignmentID != last.RoleID || claimed.Report.Epoch != last.Epoch, "role provenance absent")
	forged := *claimed
	forged.Report.AssignmentID = "fake-assignment"
	journalFailIf(t, checkpointSupervisorStatus(&forged, snapshot.Records), "fabricated role accepted")
	// Reentry is an ordinary synchronized read while the original callback is held.
	_ = f.h.Snapshot()
	release <- struct{}{}
	policy := collabReceive(t, f.h.WorkStatusResults())
	journalFailIf(t, policy.Err != nil, policy)
	collabEventually(t, func() bool { v := supervisorFacts(t, f.h); return v[len(v)-1].Phase == "status_final" })
	facts = supervisorFacts(t, f.h)
	last = facts[len(facts)-1]
	journalFailIf(t, last.StatusPending || !last.SchedulingDone || last.StatusState == "pending", last)
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalError(t, err, nil)
}

func TestCheckpointSupervisorHeldNativeCancellation(t *testing.T) {
	t.Parallel()
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	f := supervisorJournalFixture(t, SupervisorOptions{}, nil, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		original := o.Backend
		o.Prices = nil
		o.Backend = backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			if r.Agent.OutputSchema == nil {
				return original.Run(ctx, r, emit)
			}
			close(entered)
			<-ctx.Done()
			close(cancelled)
			<-release
			return Response{Text: "private held partial"}, ctx.Err()
		})
	})
	source := f.start(t, "held")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	collabDone(t, entered)
	f.control <- CollaborationControl{CancelWorkID: "held"}
	collabDone(t, cancelled)
	facts := supervisorFacts(t, f.h)
	journalFailIf(t, facts[len(facts)-1].SchedulingDone, "held native fabricated completion", facts)
	snapshot, _ := journalRead(t, f.h.journal)
	var intent, task string
	for _, r := range snapshot.Records {
		if n := r.Native; n != nil && n.SupervisorRequestID != "" {
			intent, task = n.IntentID, n.Physical.TaskID
			journalFailIf(t, n.Physical.Returned || n.Physical.Settled, "held native fabricated physical return", n)
		}
	}
	journalFailIf(t, intent == "" || task == "", "missing original accepted native")
	once.Do(func() { close(release) })
	result := collabReceive(t, f.h.SupervisorResults())
	journalFailIf(t, !errors.Is(result.Err, context.Canceled) || len(result.Turns) != 1 || result.Turns[0].Outcome.Result.Text != "private held partial", result)
	snapshot, _ = journalRead(t, f.h.journal)
	waited, accounted, ledger := 0, 0, 0
	for _, r := range snapshot.Records {
		n := r.Native
		if n == nil || n.IntentID != intent {
			continue
		}
		if n.Phase == "accounted" {
			accounted++
			journalFailIf(t, n.Money == nil || n.Money.Coverage != "unknown" || n.Money.EstimatedUSD != nil || !n.LedgerRecorded, "invented known money", n)
		}
		if n.Phase == "waited" {
			waited++
			journalFailIf(t, !n.Physical.Returned || !n.Physical.Settled || n.Physical.TaskID != task || n.Outcome == nil || n.Outcome.AccountingTaskID != task, "original settlement lost", n)
		}
	}
	for _, entry := range f.team.Ledger().Entries() {
		if entry.TaskID == task {
			ledger++
		}
	}
	journalFailIf(t, waited != 1 || accounted != 1 || ledger != 1, "duplicate original settlement", waited, accounted, ledger)
	raw := documentJSON(t, nativeDocument(t, f.h))
	journalFailIf(t, strings.Contains(string(raw), "private held partial"), "content-off leaked partial")
	_, err := checkpointDecodeDocument(raw, checkpointReadLimits{})
	journalError(t, err, nil)
}

func TestCheckpointSupervisorHeldHostDecision(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	var h *Collaboration
	denied := errors.New("private supervisor host denial")
	f := supervisorJournalFixture(t, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
			_ = h.Snapshot()
			_ = h.ID()
			close(entered)
			<-release
			return denied
		}
	})
	h = f.h
	source := f.start(t, "host")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	reply := supervisorReplyFor(call, "accept")
	reply.Decision.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
	supervisorSend(call, reply)
	collabDone(t, entered)
	facts := supervisorFacts(t, h)
	last := facts[len(facts)-1]
	journalFailIf(t, last.Phase != "proposal" || last.Applied || last.SchedulingDone || last.DecisionID != reply.Decision.ID, "proposal fabricated host commitment", last)
	select {
	case result := <-h.SupervisorResults():
		t.Fatal("held host decision already finished", result)
	default:
	}
	once.Do(func() { close(release) })
	result := collabReceive(t, h.SupervisorResults())
	journalFailIf(t, !errors.Is(result.Err, denied) || result.Decision == nil || result.Decision.Applied, result)
	facts = supervisorFacts(t, h)
	last = facts[len(facts)-1]
	journalFailIf(t, !last.SchedulingDone || last.Applied || last.Error.Category == "none", last)
	raw := documentJSON(t, nativeDocument(t, h))
	journalFailIf(t, strings.Contains(string(raw), denied.Error()), "private host denial retained")
	_, err := checkpointDecodeDocument(raw, checkpointReadLimits{})
	journalError(t, err, nil)
}

func TestCheckpointSupervisorAdmissionBounds(t *testing.T) {
	t.Parallel()
	t.Run("history", func(t *testing.T) { testCheckpointSupervisorAdmissionRejected(t, SupervisorOptions{MaxRepairs: 42}, 0) })
	t.Run("escaped-terminal", func(t *testing.T) { testCheckpointSupervisorAdmissionRejected(t, SupervisorOptions{}, 2704) })
}

func testCheckpointSupervisorAdmissionRejected(t *testing.T, options SupervisorOptions, recordBytes uint64) {
	t.Helper()
	f := supervisorJournalFixture(t, options, nil)
	source := f.start(t, "bounded")
	defer finishPeerSession(source)
	if recordBytes != 0 {
		f.h.mu.Lock()
		recordBytes, f.h.journal.snapshot.Options.MaxRecordBytes = f.h.journal.snapshot.Options.MaxRecordBytes, recordBytes
		f.h.mu.Unlock()
		defer func() {
			f.h.mu.Lock()
			f.h.journal.snapshot.Options.MaxRecordBytes = recordBytes
			f.h.mu.Unlock()
		}()
	}
	_, err := peerCall(t, source, map[string]any{"action": "propose", "key": "bounded", "content": "private proposal", "recipients": []string{"b"}})
	journalError(t, err, ErrCheckpointLimit)
	if recordBytes != 0 {
		var failure *checkpointError
		journalFailIf(t, !errors.As(err, &failure) || failure.Operation() != "supervisor_terminal_bytes", "wrong rejection owner", err)
	}
	f.h.mu.Lock()
	if recordBytes != 0 {
		f.h.journal.snapshot.Options.MaxRecordBytes = recordBytes
	}
	s := f.h.supervisor
	unchanged := len(s.records) == 0 && len(s.byRequest) == 0 && s.active == 0 && s.turns == 0 && len(s.rootTurns) == 0
	f.h.mu.Unlock()
	journalFailIf(t, !unchanged, "journal rejection consumed supervisor ownership")
	snapshot, _ := journalRead(t, f.h.journal)
	for _, r := range snapshot.Records {
		journalFailIf(t, r.Supervisor != nil, "rejected supervisor was published")
	}
	for _, r := range snapshot.Reservations {
		journalFailIf(t, r.Kind == "supervisor", "rejected supervisor retained reservation")
	}
	select {
	case call := <-f.calls:
		t.Fatal("rejected supervisor invoked model", call.request)
	default:
	}
}

func TestCheckpointSupervisorDuplicateStatus(t *testing.T) {
	t.Parallel()
	testSupervisorDuplicateStatusSuggestion(t, &CheckpointJournalOptions{MaxValidationBytes: 4 << 30})
}

func TestCheckpointSupervisorEveryDecision(t *testing.T) {
	t.Parallel()
	testSupervisorEveryDecision(t, &CheckpointJournalOptions{MaxValidationBytes: 4 << 30})
}

func TestCheckpointSupervisorProtectedTerminalAfterExhaustion(t *testing.T) {
	t.Parallel()
	f := supervisorJournalFixture(t, SupervisorOptions{}, nil)
	source := f.start(t, "exhausted")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	snapshot, _ := journalRead(t, f.h.journal)
	free := snapshot.Options.MaxEntries - snapshot.Used.Entries - snapshot.Reserved.Entries
	journalFailIf(t, free < 2, "fixture lacks pressure capacity")
	// Occupy remaining entry capacity without consuming any accepted owner's
	// previously reserved physical or terminal allowance.
	pressure, err := f.h.journal.reserve("pressure", checkpointJournalBudget{Entries: free - 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: 1})
	journalError(t, err, nil)
	defer f.h.journal.cancel(pressure)
	supervisorSend(call, supervisorReplyFor(call, "reject"))
	result := collabReceive(t, f.h.SupervisorResults())
	facts := supervisorFacts(t, f.h)
	last := facts[len(facts)-1]
	journalFailIf(t, !last.SchedulingDone || last.StatusPending || last.RequestID != result.RequestID, "exhaustion lost supervisor terminal", last, result)
	snapshot, _ = journalRead(t, f.h.journal)
	supervisorReleased(t, snapshot)
	var returned bool
	for _, r := range snapshot.Records {
		if n := r.Native; n != nil && n.SupervisorRequestID == result.RequestID && n.Phase == "waited" {
			returned = n.Physical.Returned && n.Physical.Settled
		}
	}
	journalFailIf(t, !returned, "exhaustion lost original physical return")
}

func TestCheckpointSupervisorStrictDecisionHistory(t *testing.T) {
	t.Parallel()
	f := supervisorJournalFixture(t, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return ErrCoordinatorGrant }
	})
	source := f.start(t, "denied")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	reply := supervisorReplyFor(call, "accept")
	reply.Decision.ID = strings.Repeat("\x01", 256)
	reply.Decision.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
	supervisorSend(call, reply)
	result := collabReceive(t, f.h.SupervisorResults())
	journalFailIf(t, result.Decision == nil || result.Decision.Applied || !errors.Is(result.Decision.Err, ErrCoordinatorGrant), "fixture did not deny", result)
	snapshot, _ := journalRead(t, f.h.journal)
	var deniedPhysical, deniedDecision bool
	for i, r := range snapshot.Records {
		if c := r.Coordinator; c != nil && c.DecisionID == reply.Decision.ID && c.Phase == "returned" && c.Physical != nil && c.Physical.Error.Category != "none" {
			deniedPhysical = true
		}
		journalError(t, checkpointValidateSupervisor(r, snapshot.Records[:i], 128), nil)
		if s := r.Supervisor; s != nil && (s.Phase == "decision" || s.Phase == "finished") {
			modes := []string{"commit", "intent"}
			if s.Phase == "decision" {
				deniedDecision = true
				modes = append(modes, "error")
			}
			for _, mode := range modes {
				t.Run(mode, func(t *testing.T) {
					copy := *s
					if mode == "commit" {
						copy.Applied = true
					} else if mode == "error" {
						copy.Error = checkpointSafeError{Category: "none"}
					} else {
						copy.NativeIntentID = "unrelated-native"
					}
					r.Supervisor, r.Error = &copy, copy.Error
					journalError(t, checkpointValidateSupervisor(r, snapshot.Records[:i], 128), ErrCheckpointInvalid, "fabricated supervisor history")
				})
			}
		}
	}
	journalFailIf(t, !deniedPhysical || !deniedDecision, "original denied validator or decision missing", deniedPhysical, deniedDecision)
	facts := supervisorFacts(t, f.h)
	last := facts[len(facts)-1]
	journalFailIf(t, last.DecisionID != reply.Decision.ID || !last.SchedulingDone || last.StatusPending || last.Incomplete, "escaped decision lost terminal", last)
	supervisorReleased(t, snapshot)
}
func TestCheckpointSupervisorStatusReceiptWorkAndParticipant(t *testing.T) {
	t.Parallel()
	f := supervisorJournalFixture(t, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			return WorkStatusDecision{Revision: s.Revision}, nil
		}}
	})
	for _, id := range []string{"one", "two"} {
		f.assigned <- AssignedWork{ID: id, Goal: "work", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
		journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "not admitted")
		source := collabReceive(t, f.sessions)
		peerPropose(t, source, "proposal", "b")
		call := collabReceive(t, f.calls)
		reply := supervisorReplyFor(call, "reject")
		reply.Status = &SupervisorStatusSuggestion{Key: "same-key", Kind: "completion", Content: "original suggestion", Revision: call.request.Status.Revision}
		supervisorSend(call, reply)
		collabReceive(t, f.h.SupervisorResults())
		collabReceive(t, f.h.WorkStatusResults())
		finishPeerSession(source)
	}
	snapshot, _ := journalRead(t, f.h.journal)
	var first string
	for i, r := range snapshot.Records {
		s := r.Supervisor
		if s == nil || s.Phase != "status" {
			continue
		}
		journalFailIf(t, s.StatusReportID == "", "fixture status receipt missing", s)
		if s.WorkID == "one" {
			first = s.StatusReportID
			continue
		}
		t.Run("work", func(t *testing.T) {
			journalFailIf(t, first == "" || first == s.StatusReportID, "fixture needs distinct genuine receipts")
			copy := *s
			copy.StatusReportID = first
			forgedRecord := r
			forgedRecord.Supervisor = &copy
			journalError(t, checkpointValidateSupervisor(forgedRecord, snapshot.Records[:i], 128), ErrCheckpointInvalid, "other work policy receipt")
		})
		t.Run("participant", func(t *testing.T) {
			prefix := append([]checkpointJournalRecord(nil), snapshot.Records[:i]...)
			for n, old := range prefix {
				if p := old.StatusPolicy; p != nil && p.ReportID == s.StatusReportID {
					copy := *p
					copy.Report.Participant = "other"
					prefix[n].StatusPolicy = &copy
				}
			}
			journalError(t, checkpointValidateSupervisor(r, prefix, 128), ErrCheckpointInvalid, "other participant policy receipt")
		})
	}
}
func TestCheckpointSupervisorProtectedTerminalAfterFailure(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"allowance", "long-id", "nul-id", "repair-prompt"} {
		t.Run(mode, func(t *testing.T) {
			f := supervisorJournalFixture(t, SupervisorOptions{}, nil)
			source := f.start(t, "poison")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			reply := supervisorReplyFor(call, "reject")
			f.h.mu.Lock()
			o := f.h.supervisor.byRequest[call.request.Request.ID].checkpoint
			j := f.h.journal
			incomplete := mode != "repair-prompt"
			if !incomplete {
				f.h.supervisor.options.MaxPromptBytes = len(call.native.Prompt)
				// Keep the injected owner bound in the same certified journal;
				// complete capture now checks supervisor configuration as well.
				rows, err := f.h.checkpointSupervisorConfigurationLocked(f.h.supervisor.options)
				journalError(t, err, nil)
				id, err := f.h.checkpointReserve("supervisor_configuration", 1, 1, 1)
				journalError(t, err, nil)
				journalError(t, f.h.checkpointCommitLocked(id, "supervisor_configuration", true, true, rows...), nil)
			} else if mode == "allowance" {
				j.mu.Lock()
				// Fault the ordinary allowance after actual native invocation, preserving its
				// original physical owner and every already-reserved terminal allowance.
				reservation := j.reservations[o.reservation]
				j.snapshot.Reserved = checkpointBudgetSubtract(j.snapshot.Reserved, reservation.Normal)
				reservation.Normal = checkpointJournalBudget{}
				j.reservations[o.reservation] = reservation
				j.mu.Unlock()
			} else if mode == "long-id" {
				reply.Decision.ID = strings.Repeat("x", 257)
			} else {
				reply.Decision.ID = "invalid\x00id"
			}
			f.h.mu.Unlock()
			if incomplete {
				supervisorSend(call, reply)
			} else {
				call.reply <- supervisorTestReply{response: Response{Structured: []byte(`{"private malformed"`), Accounting: testAccounting()}}
			}
			result := collabReceive(t, f.h.SupervisorResults())
			journalFailIf(t, result.Err == nil || len(result.Turns) != 1, "missing original failure", result)
			facts := supervisorFacts(t, f.h)
			last := facts[len(facts)-1]
			journalFailIf(t, last.Phase != "finished" || last.Incomplete != incomplete || last.Attempt != 0 || !last.SchedulingDone || last.StatusPending, "protected supervisor terminal stranded", last)
			snapshot, _ := journalRead(t, j)
			supervisorReleased(t, snapshot)
			var waited int
			for _, r := range snapshot.Records {
				if n := r.Native; n != nil && n.SupervisorRequestID == result.RequestID && n.Phase == "waited" {
					waited++
					journalFailIf(t, !n.Physical.Returned || !n.Physical.Settled || n.Outcome == nil || n.Outcome.TaskID != result.Turns[0].Outcome.Result.TaskID, "original native return lost", n)
				}
			}
			journalFailIf(t, waited != 1, "duplicate native return", waited)
			want := error(ErrCheckpointInvalid)
			if !incomplete {
				journalFailIf(t, len(facts) != 5 || facts[3].Phase != "repair" || f.h.Err() != nil || !errors.Is(result.Err, ErrCollaborationOverflow), "repair preflight lost normal failure", facts, result, f.h.Err())
				want = nil
			}
			_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
			journalError(t, err, want)
			if incomplete {
				_, err = f.h.CaptureCheckpoint(context.Background())
				journalError(t, err, ErrCheckpointUnsupported)
			} else {
				capturedCheckpoint(t, f.h)
			}
		})
	}
}
