package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCheckpointOwnerRoomAdmissionRevision(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"room", "connection"} {
		t.Run(mode, func(t *testing.T) {
			input := make(chan AssignedWork, 1)
			opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{
				AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: acceptWorkPolicy},
				Peers:        &PeerOptions{}, Participants: &ParticipantOptions{},
				Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)},
				Room:        &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}, {Participant: "b"}}},
			}}
			if mode == "connection" {
				opts.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b"}}
				opts.Peers, opts.Participants, opts.Room = nil, nil, nil
			}
			f := newPipelineAssignedFixture(t, true, 2, opts, nil)
			f.h.mu.Lock()
			expected := checkpointProjectRevision(f.h.assignedRoomRevisionLocked())
			f.h.mu.Unlock()
			input <- assignedInput("room-work", false)
			select {
			case a := <-f.h.AssignedAdmissions():
				journalFailIf(t, !a.Admitted, a)
			case <-time.After(3 * time.Second):
				stack := make([]byte, 65536)
				n := runtime.Stack(stack, true)
				t.Fatalf("journal admission blocked inside the room read set:\n%s", stack[:n])
			}
			actual := ownerWorkRow(t, f.h, "room-work").RoomRevision
			journalFailIf(t, actual != expected, "admission lost original room revision", actual, expected)
			for range 2 {
				finishPeerSession(collabReceive(t, f.sessions))
			}
			collabEventually(t, func() bool {
				s := roomStatus(t, f, "room-work")
				return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
			})
			s := roomStatus(t, f, "room-work")
			f.proposals <- WorkStatusProposal{WorkID: s.WorkID, Revision: s.Revision, Key: "complete", Kind: "completion", Content: "host completion"}
			outcome := collabReceive(t, f.h.AssignedOutcomes())
			journalFailIf(t, outcome.Work.Status != WorkCompleted || !outcome.Work.Settled, outcome)
			close(input)
			collabDone(t, f.h.Done())
			ownerDocumentValid(t, f.h, "room journal history invalid")
		})
	}
}

func ownerAgent(t *testing.T, options Options, name string) (*Orchestrator, *Agent) {
	t.Helper()
	team, err := New(options)
	journalError(t, err, nil)
	a, err := team.Start(context.Background(), name)
	journalError(t, err, nil)
	contentTestCleanup(t, func() {}, team.Close)
	return team, a
}
func ownerBlockedBackend(cause error) (chan struct{}, func(), Backend) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	return entered, finish, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		entered <- struct{}{}
		<-release
		return Response{}, cause
	})
}
func ownerJournalFixture(t *testing.T, o CollaborationOptions, j *CheckpointJournalOptions, b Backend) (*Collaboration, *Orchestrator, *Agent) {
	t.Helper()
	h := newRuntimeJournalTest(t, o, j)
	bridge := mustBridge(t, RoomOperations()...)
	team, a := ownerAgent(t, Options{Backend: b, Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}, Prices: testPrices()}, "a")
	journalError(t, bridge.Bind(h, "p", a), nil)
	journalError(t, h.Attach("p", a), nil)
	t.Cleanup(func() { _ = collabClose(t, h) })
	return h, team, a
}
func ownerDocumentValid(t *testing.T, h *Collaboration, args ...any) {
	t.Helper()
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{})
	journalError(t, err, nil, args...)
}
func ownerMembershipHistory(t *testing.T, h *Collaboration) []checkpointParticipantRecord {
	s, _, _ := runtimeJournalState(t, h)
	var rows []checkpointParticipantRecord
	for _, r := range s.Records {
		for _, c := range r.Changes {
			if p := c.After.Participant; p != nil {
				rows = append(rows, *p)
			}
		}
	}
	return rows
}
func ownerWorkRow(t *testing.T, h *Collaboration, id string) checkpointWorkRecord {
	t.Helper()
	_, rows, _ := runtimeJournalState(t, h)
	for _, r := range rows {
		if r.Work != nil && r.Work.WorkID == id {
			return *r.Work
		}
	}
	t.Fatal("missing work", id)
	return checkpointWorkRecord{}
}
func TestCheckpointOwnerRejectedAdmissionRefundsProvisionalCapacity(t *testing.T) {
	t.Parallel()
	input := make(chan Work, 1)
	j := &CheckpointJournalOptions{MaxReservations: 6, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}}
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input}, j, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	before, _, _ := runtimeJournalState(t, h)
	for i := 0; i < 20; i++ {
		for _, size := range []int{40000, 65500} {
			// Both the first transaction and every later update must fit.
			input <- Work{ID: "rejected", Assignee: "p", Goal: strings.Repeat("x", size)}
			receipt := collabReceive(t, h.Admissions())
			journalFailIf(t, receipt.Admitted || !errors.Is(receipt.Err, ErrCheckpointLimit), receipt)
			after, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, before.Used != after.Used || before.Reserved != after.Reserved || before.ValidationUsed != after.ValidationUsed || before.ValidationReserved != after.ValidationReserved || len(before.Reservations) != len(after.Reservations), "rejected provisional admission consumed history", after)
		}
	}
	h.mu.Lock()
	h.journal.mu.Lock()
	next := h.journal.next
	h.journal.snapshot.Position.JournalSequence = ^uint64(0)
	h.journal.mu.Unlock()
	h.mu.Unlock()
	h.admit(Work{ID: "post-reserve", Assignee: "p", Goal: "fits lifetime"})
	h.mu.Lock()
	h.journal.mu.Lock()
	allocated := h.journal.next == next+1
	h.journal.snapshot.Position = before.Position
	h.journal.mu.Unlock()
	h.mu.Unlock()
	rejected := collabReceive(t, h.Admissions())
	var failure *checkpointError
	journalFailIf(t, rejected.Admitted || !allocated || !errors.As(rejected.Err, &failure) || failure.Operation() != "journal_position", "post-reservation rejection not exercised", rejected, allocated)
	after, _, _ := runtimeJournalState(t, h)
	journalFailIf(t, before.Used != after.Used || before.Reserved != after.Reserved || before.ValidationUsed != after.ValidationUsed || before.ValidationReserved != after.ValidationReserved || len(before.Reservations) != len(after.Reservations), "post-reservation rejection consumed capacity", after)
	input <- Work{ID: "accepted", Assignee: "p", Goal: strings.Repeat("x", 16000)}
	receipt := collabReceive(t, h.Admissions())
	journalFailIf(t, !receipt.Admitted, receipt)
	collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
	after, _, _ = runtimeJournalState(t, h)
	journalFailIf(t, after.Used.Entries <= before.Used.Entries || after.Reserved != (checkpointJournalBudget{}), "accepted lifetime not retained/settled", after)
	record := ownerWorkRow(t, h, "accepted")
	journalFailIf(t, record.AdmissionSequence != 1 || record.State != "completed" || !record.Settled || record.Publication != "published", record)
}
func TestCheckpointOwnerMembershipEpochHistory(t *testing.T) {
	t.Parallel()
	input := make(chan Work)
	h, _, a := ownerJournalFixture(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	journalError(t, h.Detach("p"), nil)
	journalError(t, h.Attach("p", a), nil)
	close(input)
	collabDone(t, h.Done())
	_, rows, _ := runtimeJournalState(t, h)
	var epochs []uint64
	var states []bool
	for _, p := range ownerMembershipHistory(t, h) {
		epochs = append(epochs, p.LeaseRevision)
		states = append(states, p.Current)
		journalFailIf(t, p.Role != "participant" || p.CatalogVersion != 1 || len(p.Operations) == 0, "lost actual role/catalog", p)
	}
	journalFailIf(t, !reflect.DeepEqual(epochs, []uint64{1, 1, 3, 3}) || !reflect.DeepEqual(states, []bool{true, false, true, false}), epochs, states)
	participant := rows[3].Participant
	journalFailIf(t, participant == nil || participant.MembershipRevision != 4 || participant.GrantRevision != 2 || !participant.Retired, participant)
	ownerDocumentValid(t, h, "actual membership history invalid")
	if _, err := a.Message(context.Background(), "borrowed remains open"); err != nil {
		t.Fatal(err)
	}
}
func TestCheckpointOwnerTerminalImmutabilityBeforePhysicalReturn(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 1)
	proposals := make(chan WorkStatusProposal, 1)
	entered, finish, backend := ownerBlockedBackend(errors.New("private physical error"))
	defer finish()
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, Proposals: proposals, StatusPolicy: func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
	}}}, &CheckpointJournalOptions{}, backend)
	input <- AssignedWork{ID: "work", Goal: "goal", Assignments: []WorkAssignment{{Participant: "p", Responsibility: "worker"}}}
	receipt := collabReceive(t, h.AssignedAdmissions())
	journalFailIf(t, !receipt.Admitted, receipt)
	collabReceive(t, entered)
	admitted := ownerWorkRow(t, h, "work")
	journalFailIf(t, !admitted.Deadline.Present || admitted.TimeoutNanoseconds != int64(5*time.Minute), admitted)
	revision := h.Snapshot().AssignedWork[0].Revision
	proposals <- WorkStatusProposal{WorkID: "work", Key: "finish", Kind: "completion", Content: "host completion", Revision: revision}
	collabEventually(t, func() bool { return ownerWorkRow(t, h, "work").State == "completed" })
	original := ownerWorkRow(t, h, "work")
	journalFailIf(t, original.Settled || original.TerminalID == "" || original.Error.Category != "none", original)
	h.mu.Lock()
	h.assignedCancelLocked(h.byID["work"], context.DeadlineExceeded)
	h.mu.Unlock()
	journalError(t, h.Stop(), nil)
	later := ownerWorkRow(t, h, "work")
	journalFailIf(t, !reflect.DeepEqual(original, later), "later cancellation changed original terminal", original, later)
	select {
	case <-h.Done():
		t.Fatal("physical obligation retired before return")
	default:
	}
	finish()
	collabReceive(t, h.AssignedOutcomes())
	close(input)
	collabDone(t, h.Done())
	final := ownerWorkRow(t, h, "work")
	journalFailIf(t, !final.Settled || final.Publication != "published", final)
	final.Settled, final.Publication = original.Settled, original.Publication
	journalFailIf(t, !reflect.DeepEqual(original, final), "physical error rewrote semantic terminal", original, final)
	ownerDocumentValid(t, h)
}
func TestCheckpointOwnerOriginalManualDeadlineAndExternalClose(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"deadline", "external_close", "cancel"} {
		t.Run(action, func(t *testing.T) {
			clock := manualClockForTest(t, time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
			input := make(chan Work, 1)
			control := make(chan CollaborationControl, 1)
			entered, finish, backend := ownerBlockedBackend(nil)
			defer finish()
			h, _, a := ownerJournalFixture(t, CollaborationOptions{Work: input, Control: control, WorkTimeout: time.Minute, Limits: &CollaborationLimits{Clock: clock}}, &CheckpointJournalOptions{}, backend)
			input <- Work{ID: "work", Assignee: "p", Goal: "goal"}
			receipt := collabReceive(t, h.Admissions())
			journalFailIf(t, !receipt.Admitted, receipt)
			collabReceive(t, entered)
			before := ownerWorkRow(t, h, "work")
			deadline, _ := checkpointTime(clock.Now().Add(time.Minute))
			journalFailIf(t, before.Deadline != deadline, "deadline not original clock domain", before)
			switch action {
			case "deadline":
				journalError(t, clock.Advance(time.Minute), nil)
			case "external_close":
				go a.Close()
			case "cancel":
				control <- CollaborationControl{CancelWorkID: "work"}
			}
			collabEventually(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return h.byID["work"].context.Err() != nil })
			finish()
			outcome := collabReceive(t, h.Outcomes())
			journalFailIf(t, outcome.State != "cancelled", outcome)
			close(input)
			collabDone(t, h.Done())
			after := ownerWorkRow(t, h, "work")
			journalFailIf(t, after.Deadline != before.Deadline || after.State != "cancelled" || !after.Settled || !after.CancellationRequested, after)
			s, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, s.Reserved != (checkpointJournalBudget{}), "cleanup retained capacity", s.Reserved)
		})
	}
}
func TestCheckpointOwnerOverflowRetainsTerminalAndClosesOnce(t *testing.T) {
	t.Parallel()
	input := make(chan Work, 2)
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input, OutcomeCapacity: 1, AdmissionCapacity: 2}, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	for _, id := range []string{"one", "two"} {
		input <- Work{ID: id, Assignee: "p", Goal: "goal"}
		receipt := collabReceive(t, h.Admissions())
		journalFailIf(t, !receipt.Admitted, receipt)
	}
	collabDone(t, h.Done())
	journalFailIf(t, !errors.Is(h.Err(), ErrCollaborationOverflow), h.Err())
	s, rows, _ := runtimeJournalState(t, h)
	journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || !rows[2].Lifecycle.Done || rows[2].Lifecycle.Reason != "overflow", s.Reserved, rows[2])
	publications := map[string]int{}
	for _, id := range []string{"one", "two"} {
		r := ownerWorkRow(t, h, id)
		publications[r.Publication]++
		journalFailIf(t, !r.Settled || r.TerminalID == "", r)
	}
	journalFailIf(t, publications["published"] != 1 || publications["overflow"] != 1, publications)
	journalFailIf(t, len(h.Snapshot().Work) != 2, "terminal snapshot lost")
	capturedCheckpoint(t, h)
	err := collabClose(t, h)
	journalFailIf(t, !errors.Is(err, ErrCollaborationOverflow), err)
	// Caller-owned input is still open after SDK completion.
	input <- Work{ID: "caller_still_owns_input"}
	close(input)
}

func TestCheckpointOwnerExhaustedNormalCapacityPreservesTerminalCleanup(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 1)
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: acceptWorkPolicy}}, &CheckpointJournalOptions{}, backend)
	input <- AssignedWork{ID: "work", Goal: "goal", Assignments: []WorkAssignment{{Participant: "p", Responsibility: "worker"}}}
	receipt := collabReceive(t, h.AssignedAdmissions())
	journalFailIf(t, !receipt.Admitted, receipt)
	collabReceive(t, entered)
	h.mu.Lock()
	// Inject exhaustion of ordinary validation capacity while keeping the exact
	// already accepted protected terminal allowances. No reservation is replenished.
	h.journal.mu.Lock()
	h.journal.snapshot.ValidationUsed = h.journal.snapshot.Options.MaxValidationBytes - h.journal.snapshot.ValidationReserved
	h.journal.mu.Unlock()
	w := h.byID["work"]
	h.assignedTerminalLocked(w, WorkCompleted)
	reentered := h.stopping || w.assigned.row.Status != WorkCompleted
	h.signal()
	h.mu.Unlock()
	journalFailIf(t, reentered, "journal failure reentered a half-written original owner")
	collabEventually(t, func() bool { return errors.Is(h.Err(), ErrCheckpointLimit) })
	finish()
	collabDone(t, h.Done())
	final := ownerWorkRow(t, h, "work")
	s, _, _ := runtimeJournalState(t, h)
	journalFailIf(t, final.State != "completed" || !final.Settled || s.Reserved != (checkpointJournalBudget{}), "protected terminal cleanup lost", final, s.Reserved, s.Reservations, s.Records)
}

func TestCheckpointOwnerSupervisorRoleComesFromOriginalLease(t *testing.T) {
	t.Parallel()
	input := make(chan Work)
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	_, agent := ownerAgent(t, Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		t.Error("idle supervisor ran native work")
		return Response{}, nil
	}), Agents: map[string]AgentConfig{"supervisor": {Provider: Codex, OutputSchema: CoordinatorOutputSchema()}}}, "supervisor")
	journalError(t, h.AttachSupervisor("boss", agent, SupervisorOptions{}), nil)
	journalError(t, h.DetachSupervisor(), nil)
	journalError(t, h.AttachSupervisor("boss", agent, SupervisorOptions{}), nil)
	close(input)
	collabDone(t, h.Done())
	var epochs []uint64
	for _, p := range ownerMembershipHistory(t, h) {
		if p.Participant == "boss" {
			journalFailIf(t, p.Role != "supervisor" || p.CatalogVersion != 1 || len(p.Operations) != 0, "inferred or missing idle role", p)
			epochs = append(epochs, p.LeaseRevision)
		}
	}
	journalFailIf(t, !reflect.DeepEqual(epochs, []uint64{1, 1, 2, 2}), epochs)
	ownerDocumentValid(t, h)
}

func TestCheckpointOwnerFreshLeaseCanChangeOriginalRole(t *testing.T) {
	t.Parallel()
	input := make(chan Work)
	h := newRuntimeJournalTest(t, CollaborationOptions{Work: input, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}, &CheckpointJournalOptions{})
	bridge := mustBridge(t, RoomOperations()...)
	_, agent := ownerAgent(t, Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: CoordinatorOutputSchema(), Tools: []Tool{bridge.Tool()}}}}, "a")
	journalError(t, bridge.Bind(h, "same", agent), nil)
	journalError(t, h.Attach("same", agent), nil)
	journalError(t, h.Detach("same"), nil)
	journalError(t, h.AttachSupervisor("same", agent, SupervisorOptions{}), nil)
	close(input)
	collabDone(t, h.Done())
	ownerDocumentValid(t, h, "new original lease role rejected")
}

func TestCheckpointOwnerFullAdmissionAndEventPortsUseLifecycleCleanup(t *testing.T) {
	t.Parallel()
	for _, port := range []string{"admissions", "events"} {
		t.Run(port, func(t *testing.T) {
			input := make(chan Work, 2)
			options := CollaborationOptions{Work: input}
			count := 1
			if port == "admissions" {
				options.AdmissionCapacity = 1
				count = 2
			} else {
				options.EventCapacity = 1
			}
			h, _, _ := ownerJournalFixture(t, options, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
			for _, id := range []string{"one", "two"}[:count] {
				input <- Work{ID: id, Assignee: "p", Goal: "goal"}
			}
			close(input)
			collabDone(t, h.Done())
			journalFailIf(t, !errors.Is(h.Err(), ErrCollaborationOverflow), h.Err())
			s, rows, _ := runtimeJournalState(t, h)
			journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || !rows[2].Lifecycle.Done || rows[2].Lifecycle.Reason != "overflow", "owned port overflow lost cleanup", s.Reserved, rows[2])
			for _, w := range h.Snapshot().Work {
				record := ownerWorkRow(t, h, w.WorkID)
				journalFailIf(t, !record.Settled || record.TerminalID == "", record)
			}
		})
	}
}

func TestCheckpointOwnerRebindRetainsOriginalRecipients(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 1)
	proposals := make(chan WorkStatusProposal, 1)
	control := make(chan CollaborationControl, 1)
	h, _, a := ownerJournalFixture(t, CollaborationOptions{Control: control, WorkOwnership: &WorkOwnershipOptions{}, AssignedWork: &AssignedWorkOptions{Work: input, Proposals: proposals, StatusPolicy: acceptWorkPolicy}}, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	input <- AssignedWork{ID: "original", Goal: "goal", Assignments: []WorkAssignment{{Participant: "p", Responsibility: "worker"}}}
	journalFailIf(t, !collabReceive(t, h.AssignedAdmissions()).Admitted, "original admission rejected")
	// Native return advances the exact proposal revision. Wait for that original
	// return before testing recipient identity across a later alias rebind.
	collabEventually(t, func() bool { return h.Snapshot().AssignedWork[0].Assignments[0].Outcome != nil })
	proposals <- WorkStatusProposal{WorkID: "original", Revision: h.Snapshot().AssignedWork[0].Revision, Key: "complete", Kind: "completion", Content: "done"}
	collabReceive(t, h.AssignedOutcomes())
	collabEventually(t, func() bool { return h.Snapshot().AssignedWork[0].Settled })
	input <- AssignedWork{ID: "claimable", Goal: "goal", Assignments: []WorkAssignment{{Claimable: true, Candidates: []string{"p"}, Responsibility: "optional worker"}}}
	journalFailIf(t, !collabReceive(t, h.AssignedAdmissions()).Admitted, "claimable admission rejected")
	control <- CollaborationControl{CancelWorkID: "claimable"}
	collabReceive(t, h.AssignedOutcomes())
	collabEventually(t, func() bool { return findOwnershipWork(t, h, "claimable").Settled })
	journalError(t, h.Detach("p"), nil)
	bridge := &CollaborationBridge{catalog: a.c.collaborationTools.catalog}
	journalError(t, bridge.Bind(h, "q", a), nil)
	journalError(t, h.Attach("q", a), nil)
	close(input)
	collabDone(t, h.Done())
	doc := nativeDocument(t, h)
	_, err := checkpointDecodeDocument(documentJSON(t, doc), checkpointReadLimits{})
	journalError(t, err, nil)
	// A fresh forged assignment cannot borrow an earlier alias from history.
	history := map[checkpointReference]checkpointStateRecord{}
	for _, record := range doc.Journal.Records {
		for _, change := range record.Changes {
			row := *change.After
			history[checkpointReference{row.Kind, row.ID, row.Version}] = row
		}
	}
	for _, row := range doc.Records {
		if row.Assignment != nil {
			copy := *row.Assignment
			row.ID, copy.AssignmentID, copy.TaskID = "forged", "forged", ""
			row.Assignment = &copy
			forged := append(append([]checkpointStateRecord(nil), doc.Records...), row)
			err = checkpointValidateRecordCutHistory(forged, doc.Content, checkpointReadLimits{}, history)
			var failure *checkpointError
			journalFailIf(t, !errors.As(err, &failure) || failure.Operation() != "graph_reference", "forged historical identity did not fail its original reference", err)
			if copy.Unowned {
				copy.Candidates = []string{"q"}
			} else {
				copy.Participant = "q"
			}
			journalError(t, checkpointValidateRecordCutHistory(forged, doc.Content, checkpointReadLimits{}, history), nil)
		}
	}
}

func TestCheckpointOwnerCatalogFitsRelease(t *testing.T) {
	t.Parallel()
	for _, count := range []int{1, 64} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			input := make(chan Work)
			h := newRuntimeJournalTest(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{MaxRecordBytes: 8192})
			ops := make([]CollaborationOperation, count)
			for i := range ops {
				ops[i] = CollaborationPeerOperation()
				ops[i].Name = fmt.Sprintf("op%046d", i)
			}
			bridge := mustBridge(t, ops...)
			_, a := ownerAgent(t, Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				t.Error("idle member ran")
				return Response{}, nil
			}), Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}}, "a")
			journalError(t, bridge.Bind(h, "p", a), nil)
			before, _, _ := runtimeJournalState(t, h)
			err := h.Attach("p", a)
			if count == 64 {
				journalError(t, err, ErrCheckpointLimit)
				after, _, _ := runtimeJournalState(t, h)
				journalFailIf(t, !reflect.DeepEqual(before, after), "rejected catalog consumed history")
			} else {
				journalError(t, err, nil)
			}
			close(input)
			collabDone(t, h.Done())
			final, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, h.Err() != nil || final.Reserved != (checkpointJournalBudget{}) || final.ValidationReserved != 0, "catalog lost protected release", h.Err())
		})
	}
}
