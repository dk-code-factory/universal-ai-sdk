package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// Named tools require the core before Start; the generic bridge is installed
// before the core exists. These are the two supported construction paths.
func callbackFixture(t *testing.T, generic, counted bool, j *CheckpointJournalOptions, operations ...CollaborationOperation) (*Collaboration, *Orchestrator, *Agent, chan Work, chan collaborationToolSession) {
	t.Helper()
	input, sessions := make(chan Work, 4), make(chan collaborationToolSession, 4)
	o := collaborationOptions{CollaborationOptions: CollaborationOptions{Work: input, Peers: &PeerOptions{}}, Journal: j}
	if counted {
		o.WorkOwnership = &WorkOwnershipOptions{}
	}
	var h *Collaboration
	var bridge *CollaborationBridge
	var tools []Tool
	var err error
	if generic {
		bridge = mustBridge(t, operations...)
		tools = []Tool{bridge.Tool()}
	} else {
		h, err = newPreparedCollaboration(context.Background(), o)
		if err != nil {
			t.Fatal(err)
		}
		tools, err = h.Tools("p", operations...)
		if err != nil {
			t.Fatal(err)
		}
	}
	team, a := toolTestTeam(t, tools, toolSessionBackend(sessions))
	if generic {
		h, err = newPreparedCollaboration(context.Background(), o)
		if err != nil {
			t.Fatal(err)
		}
		if err = bridge.Bind(h, "p", a); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = collabClose(t, h) })
	h.mu.Lock()
	err = h.startLocked()
	h.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	return h, team, a, input, sessions
}
func callbackFacts(t *testing.T, h *Collaboration) []checkpointCallbackRecord {
	t.Helper()
	s, _, _ := runtimeJournalState(t, h)
	var rows []checkpointCallbackRecord
	for _, r := range s.Records {
		if r.Callback != nil {
			rows = append(rows, *r.Callback)
		}
	}
	return rows
}
func callbackLast(t *testing.T, h *Collaboration) checkpointCallbackRecord {
	t.Helper()
	rows := callbackFacts(t, h)
	if len(rows) == 0 {
		t.Fatal("missing callback facts")
	}
	return rows[len(rows)-1]
}
func TestCheckpointCallbackHeldCancellationAndReentry(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, counted := range []bool{false, true} {
			t.Run(fmt.Sprint(generic, counted), func(t *testing.T) {
				entered, release := make(chan CollaborationInvocation, 1), make(chan struct{})
				var once sync.Once
				var h *Collaboration
				op := testOperation(func(ctx context.Context, inv CollaborationInvocation, _ json.RawMessage) (any, error) {
					_ = h.Snapshot() // Reentrant reads must not retain journal/owner locks.
					if err := h.SetToolGrants("p"); err != nil {
						return nil, err
					}
					entered <- inv
					<-release // Deliberately ignore the now-cancelled grant context.
					return "private callback result", errors.New("private callback error")
				})
				var team *Orchestrator
				var input chan Work
				var sessions chan collaborationToolSession
				h, team, _, input, sessions = callbackFixture(t, generic, counted, &CheckpointJournalOptions{}, op)
				t.Cleanup(func() { once.Do(func() { close(release) }) })
				s := submitToolWork(t, h, input, sessions, "work")
				done := make(chan error, 1)
				joined := make(chan struct{})
				t.Cleanup(func() { once.Do(func() { close(release) }); collabDone(t, joined) })
				go func() {
					defer close(joined)
					_, err := assignedTool(t, s, "report", map[string]any{"text": "private argument"})
					done <- err
				}()
				inv := collabReceive(t, entered)
				row := callbackLast(t, h)
				if row.Phase != "invoked" || row.Physical.Returned || row.Physical.ProtocolReleased || row.Protocol || row.Physical.TaskID != inv.TaskID || row.MembershipRevision != inv.MembershipRevision || row.GrantRevision != inv.GrantRevision {
					t.Fatal(row, inv)
				}
				h.mu.Lock()
				active, revision := h.callbackActive, h.callbackRevision
				h.mu.Unlock()
				if counted && (active != 1 || revision != 1) || !counted && (active != 0 || revision != 0) {
					t.Fatal("observation changed scheduling", active, revision)
				}
				capturedCheckpoint(t, h)
				h.mu.Lock()
				owners := h.checkpointOwners.callbacks
				h.checkpointOwners.callbacks = nil
				h.mu.Unlock()
				c, missing := h.CaptureCheckpoint(context.Background())
				h.mu.Lock()
				h.checkpointOwners.callbacks = owners
				h.mu.Unlock()
				if c != nil || !errors.Is(missing, ErrCheckpointUnsupported) {
					t.Fatal("missing physical callback accepted", missing)
				}
				finishToolWork(t, h, s) // Native return/accounting does not return the callback.
				if callbackLast(t, h).Physical.Returned || len(team.Ledger().Entries()) != 1 {
					t.Fatal("native completion discharged callback")
				}
				close(input)
				if !counted {
					collabDone(t, h.Done())
				}
				once.Do(func() { close(release) })
				if err := collabReceive(t, done); err == nil {
					t.Fatal("lost callback error")
				}
				collabDone(t, h.Done())
				row = callbackLast(t, h)
				if row.Phase != "returned" || !row.Physical.Returned || !row.Physical.Settled || row.Physical.Error.Category == "none" || row.Physical.ProtocolReleased {
					t.Fatal(row)
				}
				state, _, _ := runtimeJournalState(t, h)
				if state.Reserved != (checkpointJournalBudget{}) || len(team.Ledger().Entries()) != 1 {
					t.Fatal("capacity/accounting changed", state.Reserved)
				}
				raw := documentJSON(t, nativeDocument(t, h))
				if bytes.Contains(raw, []byte("private argument")) || bytes.Contains(raw, []byte("private callback")) {
					t.Fatal("private content retained")
				}
				if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{}); err != nil {
					t.Fatal(err)
				}
				capturedCheckpoint(t, h)
			})
		}
	}
}
func TestCheckpointCallbackProtocolReleaseBeforePhysicalReturn(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			released, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var h *Collaboration
			// Exercise the canonical ticket's synchronized handoff with an explicit
			// post-handoff return gate. Host overrides cannot retain this identity.
			op := protocolCollaborationOperation(testOperation(func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
				cb := protocolCallbackFromContext(ctx)
				h.mu.Lock()
				cb.finishLocked(h)
				h.mu.Unlock()
				_ = h.Snapshot()
				close(released)
				<-release
				return "receipt", nil
			}))
			var input chan Work
			var sessions chan collaborationToolSession
			h, _, _, input, sessions = callbackFixture(t, generic, true, &CheckpointJournalOptions{}, op)
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			s := submitToolWork(t, h, input, sessions, "work")
			done := make(chan error, 1)
			joined := make(chan struct{})
			t.Cleanup(func() { once.Do(func() { close(release) }); collabDone(t, joined) })
			go func() {
				defer close(joined)
				_, err := assignedTool(t, s, "report", map[string]any{"text": "handoff"})
				done <- err
			}()
			collabDone(t, released)
			h.mu.Lock()
			active, workActive, revision := h.callbackActive, h.byID["work"].callbacks, h.callbackRevision
			h.mu.Unlock()
			row := callbackLast(t, h)
			if active != 0 || workActive != 0 || revision != 1 || row.Phase != "released" || !row.Physical.ProtocolReleased || row.Physical.Returned {
				t.Fatal("handoff/return conflated", row, active, workActive, revision)
			}
			finishToolWork(t, h, s)
			close(input)
			collabDone(t, h.Done()) // Preserve original early scheduler/lifecycle finish.
			if !ownerWorkRow(t, h, "work").Settled || callbackLast(t, h).Physical.Settled {
				t.Fatal("work semantic settlement erased callback obligation")
			}
			before, _, _ := runtimeJournalState(t, h)
			if before.Reserved.Physical == 0 {
				t.Fatal("physical terminal allowance released")
			}
			once.Do(func() { close(release) })
			if err := collabReceive(t, done); err != nil {
				t.Fatal(err)
			}
			var phases []string
			for _, r := range callbackFacts(t, h) {
				phases = append(phases, r.Phase)
			}
			if !reflect.DeepEqual(phases, []string{"admitted", "invoked", "released", "returned"}) || !callbackLast(t, h).Physical.ProtocolReleased {
				t.Fatal(phases)
			}
			if _, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestCheckpointCallbackCanonicalAndCopiedImplementation(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			op := CollaborationPeerOperation()
			copy := op
			copy.Name = "host_peer"
			copy.Execute = func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }
			h, _, _, input, sessions := callbackFixture(t, generic, false, &CheckpointJournalOptions{}, op, copy)
			s := submitToolWork(t, h, input, sessions, "work")
			for _, name := range []string{"peer", "peer", "host_peer"} {
				if _, err := assignedTool(t, s, name, map[string]any{"action": "receive"}); err != nil {
					t.Fatal(err)
				}
			}
			finishToolWork(t, h, s)
			close(input)
			collabDone(t, h.Done())
			rows := callbackFacts(t, h)
			var ids []string
			for _, r := range rows {
				if r.Phase == "returned" {
					ids = append(ids, r.ID)
					if r.Physical.ProtocolReleased != (r.Operation == "peer") {
						t.Fatal(r)
					}
				}
			}
			if len(ids) != 3 || ids[0] == ids[1] || ids[1] == ids[2] {
				t.Fatal("repeated callbacks share identity", ids)
			}
			if _, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestCheckpointCallbackAdmissionBudgetRejectsBeforeHostEntry(t *testing.T) {
	t.Parallel()
	called := false
	h, _, _, input, sessions := callbackFixture(t, false, true, &CheckpointJournalOptions{MaxReservations: 5}, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
		called = true
		return nil, nil
	}))
	s := submitToolWork(t, h, input, sessions, "work")
	before, _, _ := runtimeJournalState(t, h)
	if _, err := assignedTool(t, s, "report", map[string]any{"text": "reject"}); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal(err)
	}
	after, _, _ := runtimeJournalState(t, h)
	h.mu.Lock()
	active, revision := h.callbackActive, h.callbackRevision
	h.mu.Unlock()
	if called || active != 0 || revision != 0 || before.Used != after.Used || before.Reserved != after.Reserved || len(callbackFacts(t, h)) != 0 {
		t.Fatal("failed reservation admitted callback")
	}
	finishToolWork(t, h, s)
	close(input)
	collabDone(t, h.Done())
}

func TestCheckpointCallbackNestedReentryAndHistoryValidation(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			var session collaborationToolSession
			var h *Collaboration
			op := testOperation(func(ctx context.Context, _ CollaborationInvocation, input json.RawMessage) (any, error) {
				_ = h.Snapshot()
				if bytes.Contains(input, []byte("outer")) {
					nested := session
					nested.ctx = ctx
					return assignedTool(t, nested, "report", map[string]any{"text": "inner"})
				}
				return nil, nil
			})
			var input chan Work
			var sessions chan collaborationToolSession
			h, _, _, input, sessions = callbackFixture(t, generic, true, &CheckpointJournalOptions{}, op)
			session = submitToolWork(t, h, input, sessions, "work")
			if _, err := assignedTool(t, session, "report", map[string]any{"text": "outer"}); err != nil {
				t.Fatal(err)
			}
			finishToolWork(t, h, session)
			close(input)
			collabDone(t, h.Done())
			rows := callbackFacts(t, h)
			if len(rows) != 6 || rows[0].ID == rows[2].ID || rows[0].ID != rows[5].ID || rows[2].ID != rows[4].ID || rows[0].Physical.TaskID != rows[2].Physical.TaskID {
				t.Fatal("nested callback identity lost", rows)
			}
			d := nativeDocument(t, h)
			raw := documentJSON(t, d)
			if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{}); err != nil {
				t.Fatal(err)
			}
			reject := func(t *testing.T, changed checkpointStateDocument, operation string) {
				t.Helper()
				_, err := checkpointDecodeDocument(documentJSON(t, changed), checkpointReadLimits{})
				var failure *checkpointError
				if !errors.As(err, &failure) || failure.Operation() != operation {
					t.Fatal("forged callback history accepted or wrong guard", operation, err)
				}
			}
			for name, mutate := range map[string]func(*checkpointCallbackRecord){
				"id":           func(c *checkpointCallbackRecord) { c.ID = strings.Repeat("x", len(c.ID)) },
				"grant":        func(c *checkpointCallbackRecord) { c.GrantRevision++ },
				"lease":        func(c *checkpointCallbackRecord) { c.MembershipRevision++ },
				"task":         func(c *checkpointCallbackRecord) { c.Physical.TaskID = strings.Repeat("x", len(c.Physical.TaskID)) },
				"early_return": func(c *checkpointCallbackRecord) { c.Physical.Returned = true },
				"host_release": func(c *checkpointCallbackRecord) { c.Physical.ProtocolReleased = true },
				"phase":        func(c *checkpointCallbackRecord) { c.Phase = "unknown" },
			} {
				t.Run(name, func(t *testing.T) {
					var changed checkpointStateDocument
					if err := json.Unmarshal(raw, &changed); err != nil {
						t.Fatal(err)
					}
					for _, r := range changed.Journal.Records {
						if r.Callback != nil && r.Callback.Phase == "invoked" {
							mutate(r.Callback)
							break
						}
					}
					reject(t, changed, "callback_history")
				})
			}
			// Even a consistently forged original task must precede admission in
			// the real native prefix; final/current membership cannot invent it.
			for _, r := range d.Journal.Records {
				if r.Callback != nil {
					r.Callback.Physical.TaskID = strings.Repeat("x", len(r.Callback.Physical.TaskID))
				}
			}
			if len(documentJSON(t, d)) != len(raw) {
				t.Fatal("identity forgery changed accounting bytes")
			}
			reject(t, d, "document_callback_identity")
		})
	}
}

func TestCheckpointCallbackPoisonedReleaseRetainsProtectedReturn(t *testing.T) {
	t.Parallel()
	entered, releaseProtocol, released, returnGate := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var protocolOnce, returnOnce sync.Once
	var h *Collaboration
	op := protocolCollaborationOperation(testOperation(func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
		close(entered)
		<-releaseProtocol
		h.mu.Lock()
		protocolCallbackFromContext(ctx).finishLocked(h)
		h.mu.Unlock()
		close(released)
		<-returnGate
		return nil, nil
	}))
	var input chan Work
	var sessions chan collaborationToolSession
	var team *Orchestrator
	h, team, _, input, sessions = callbackFixture(t, false, true, &CheckpointJournalOptions{}, op)
	t.Cleanup(func() {
		protocolOnce.Do(func() { close(releaseProtocol) })
		returnOnce.Do(func() { close(returnGate) })
	})
	s := submitToolWork(t, h, input, sessions, "work")
	done := make(chan error, 1)
	joined := make(chan struct{})
	t.Cleanup(func() {
		protocolOnce.Do(func() { close(releaseProtocol) })
		returnOnce.Do(func() { close(returnGate) })
		collabDone(t, joined)
	})
	go func() {
		defer close(joined)
		_, err := assignedTool(t, s, "report", map[string]any{"text": "held"})
		done <- err
	}()
	collabDone(t, entered)
	h.journal.mu.Lock()
	h.journal.snapshot.ValidationUsed = h.journal.snapshot.Options.MaxValidationBytes - h.journal.snapshot.ValidationReserved
	h.journal.mu.Unlock()
	protocolOnce.Do(func() { close(releaseProtocol) })
	collabDone(t, released)
	collabEventually(t, func() bool {
		h.mu.Lock()
		stopping := h.stopping
		h.mu.Unlock()
		return stopping && team.Status().Running == 0 && team.Status().Finalizing == 0
	})
	if callbackLast(t, h).Physical.Returned {
		t.Fatal("failed release invented physical return")
	}
	returnOnce.Do(func() { close(returnGate) })
	collabReceive(t, done)
	row := callbackLast(t, h)
	if !row.Incomplete || row.Phase != "returned" || !row.Physical.Returned || !row.Physical.ProtocolReleased || !row.Physical.Settled {
		t.Fatal("lost protected real return", row)
	}
	close(s.finish)
	close(input)
	collabDone(t, h.Done())
	state, _, _ := runtimeJournalState(t, h)
	if state.Reserved != (checkpointJournalBudget{}) || state.ValidationReserved != 0 {
		t.Logf("reservations: %+v", state.Reservations)
		h.mu.Lock()
		for _, intent := range h.byID["work"].legacyOwner.intents {
			o := intent.checkpoint
			o.mu.Lock()
			t.Logf("actual native shadow: %+v observation error: %v", o.physical, o.err)
			var prior checkpointPhysicalRecord
			for _, record := range state.Records {
				if record.Native != nil && record.Native.IntentID == o.id {
					prior = record.Native.Physical
				}
			}
			actual := checkpointNativePhysical(o.physical, "waited", "", false, o.physical.Error)
			want := checkpointNativePhysical(prior, "finalizing", "", prior.Invoked, actual.Error)
			want = checkpointNativePhysical(want, "accounted", "", prior.Invoked, actual.Error)
			want = checkpointNativePhysical(want, "waited", "", prior.Invoked, actual.Error)
			t.Logf("native incomplete reconstruction predicate: prior.Error=%+v actual.Error=%+v want.Error=%+v equal=%t", prior.Error, actual.Error, want.Error, actual == want)
			o.mu.Unlock()
		}
		h.mu.Unlock()
		t.Fatal("lost accepted terminal allowance", state.Reserved, state.ValidationReserved)
	}
	if _, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{}); err == nil {
		t.Fatal("poisoned history enabled complete capture")
	}
}

func TestCheckpointCallbackAdmissionProtectsReturnBytes(t *testing.T) {
	t.Parallel()
	inv := CollaborationInvocation{Correlation: Correlation{CollaborationID: "collaboration", WorkID: "work", Participant: "p"}, AgentID: "agent", TaskID: "task", MembershipRevision: 1, GrantRevision: 1}
	makeCallback := func(limit uint64) *collaborationCallback {
		j, err := newCheckpointJournal("origin", checkpointJournalOptions{MaxRecordBytes: limit})
		if err != nil {
			t.Fatal(err)
		}
		return &collaborationCallback{h: &Collaboration{journal: j}}
	}
	probe := makeCallback(0)
	if err := probe.checkpointAdmitLocked(inv, "report"); err != nil {
		t.Fatal(err)
	}
	snapshot, _, err := probe.h.journal.read()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(snapshot.Records[0])
	if err != nil {
		t.Fatal(err)
	}
	// The admission fits, but the later return's safe error and counters grow.
	callback := makeCallback(uint64(len(raw)) + 8)
	if err := callback.checkpointAdmitLocked(inv, "report"); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("admitted without complete return capacity", err)
	}
	snapshot, _, err = callback.h.journal.read()
	if err != nil || callback.checkpoint != nil || len(snapshot.Records) != 0 || snapshot.Reserved != (checkpointJournalBudget{}) {
		t.Fatal("failed preflight retained admission", snapshot, err)
	}
}
