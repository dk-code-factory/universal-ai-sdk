package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func deliveryFixture(t *testing.T, held ...bool) (*assignedFixture, map[string]collaborationToolSession) {
	t.Helper()
	input := make(chan AssignedWork, 1)
	var f *assignedFixture
	hold, cancelHold := context.WithCancel(context.Background())
	backend := backendFunc(func(ctx context.Context, request Request, emit func(Event)) (Response, error) {
		if len(held) != 0 && strings.Contains(request.Prompt, "private message") {
			ctx = hold
		}
		return toolSessionBackend(f.sessions).Run(ctx, request, emit)
	})
	f = newPipelineAssignedFixture(t, true, 2, collaborationOptions{Journal: &CheckpointJournalOptions{MaxBytes: 2 << 20, MaxRecordBytes: 16 << 10, MaxValidationBytes: 4 << 30}, CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}}, nil, backend)
	t.Cleanup(cancelHold)
	f.input = input
	sessions := f.start(t, "delivery", false)
	for _, session := range sessions {
		coordinatorFinishOnCleanup(t, session)
	}
	return f, sessions
}
func deliveryFacts(t *testing.T, h *Collaboration) []checkpointDeliveryEvent {
	t.Helper()
	state, _ := journalRead(t, h.journal)
	var facts []checkpointDeliveryEvent
	for _, record := range state.Records {
		if record.DeliveryEvent != nil {
			facts = append(facts, *record.DeliveryEvent)
		}
	}
	return facts
}
func deliveryDecision(t *testing.T, f *assignedFixture, sessions map[string]collaborationToolSession, kind string) PeerDecision {
	t.Helper()
	_, err := assignedTool(t, sessions["a"], "peer", map[string]any{"action": "propose", "key": "message", "recipients": []string{"b"}, "content": "private message"})
	journalError(t, err, nil)
	proposal := collabReceive(t, f.h.PeerProposals())
	d := peerDecisionFor(proposal, "decision", kind)
	if kind == "redirect" {
		d.Content = "private redirected message"
	}
	if kind == "reject" {
		d.Recipients = nil
	}
	return d
}
func TestCheckpointDeliveryOriginalInboxAndFallback(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"inbox", "fallback", "redirect", "reject"} {
		t.Run(mode, func(t *testing.T) {
			f, sessions := deliveryFixture(t)
			kind := "approve"
			if mode == "redirect" || mode == "reject" {
				kind = mode
			}
			d := deliveryDecision(t, f, sessions, kind)
			h := f.h
			h.mu.Lock()
			d.Revision = h.peerRevisionLocked()
			h.peerDecisionLocked(d)
			result := h.peers.byDecision[d.ID]
			h.peerDecisionLocked(d)
			h.mu.Unlock()
			journalFailIf(t, !result.Applied, result)
			state, _ := journalRead(t, h.journal)
			var decision *checkpointPeerDecision
			for _, record := range state.Records {
				if record.PeerDecision != nil {
					decision = record.PeerDecision
				}
			}
			journalFailIf(t, decision == nil || decision.Kind != kind || decision.Expected != decision.Observed || decision.SourceTaskID != sessions["a"].request.TaskID || len(decision.Candidates) != 1, decision)
			if mode == "reject" {
				journalFailIf(t, len(deliveryFacts(t, h)) != 0, "rejection delivered")
				doc := nativeDocument(t, h)
				r := &doc.Journal.Records[len(doc.Journal.Records)-1]
				for i := len(doc.Journal.Records) - 1; i >= 0; i-- {
					if doc.Journal.Records[i].PeerDecision != nil {
						r = &doc.Journal.Records[i]
						break
					}
				}
				journalFailIf(t, r.PeerDecision == nil || r.PeerDecision.ID != d.ID, "original decision missing")
				before, _ := json.Marshal(r)
				r.PeerDecision.Kind, r.PeerDecision.Recipients, r.PeerDecision.DeliveryIDs = "approve", r.PeerDecision.Candidates, []string{"missing-delivery"}
				after, _ := json.Marshal(r)
				delta := uint64(len(after) - len(before))
				doc.Journal.Used.Bytes += delta
				// Each later original proposal cut validates this causal prefix.
				doc.Journal.ValidationUsed += delta * (uint64(len(doc.Journal.Records)) - r.Sequence + 1)
				for i := range doc.Journal.Reservations {
					if doc.Journal.Reservations[i].ID == r.ReservationID {
						doc.Journal.Reservations[i].Consumed.Bytes += delta
					}
				}
				_, err := checkpointDecodeDocument(documentJSON(t, doc), checkpointReadLimits{})
				var invalid *checkpointError
				journalFailIf(t, !errors.As(err, &invalid) || invalid.Operation() != "delivery_outputs", "missing approved output accepted", err)
				return
			}
			collabEventually(t, func() bool { return len(deliveryFacts(t, h)) == 2 })
			approved := deliveryFacts(t, h)[0]
			journalFailIf(t, approved.Delivery.Recipient.AssignmentID == "" || approved.Delivery.Recipient.Epoch == 0, approved)
			forged := approved
			forged.Delivery.Recipient.AssignmentID = "other-assignment"
			journalFailIf(t, checkpointDeliveryAuthorization(forged, state.Records), "invented recipient approved")
			if mode == "inbox" {
				baseline := nativeDocument(t, h)
				for _, mutation := range []string{"delete", "reorder", "forge"} {
					var doc checkpointStateDocument
					journalError(t, json.Unmarshal(documentJSON(t, baseline), &doc), nil)
					for i, r := range doc.Journal.Records {
						if r.PeerDecision == nil {
							continue
						}
						switch mutation {
						case "delete":
							doc.Journal.Records = append(doc.Journal.Records[:i], doc.Journal.Records[i+1:]...)
						case "reorder":
							doc.Journal.Records[i], doc.Journal.Records[i+1] = doc.Journal.Records[i+1], doc.Journal.Records[i]
						case "forge":
							doc.Journal.Records[i+1].DeliveryEvent.Delivery.Recipient.AssignmentID = "other-assignment"
						}
						break
					}
					_, err := checkpointDecodeDocument(documentJSON(t, doc), checkpointReadLimits{})
					var invalid *checkpointError
					journalFailIf(t, !errors.As(err, &invalid) || invalid.Operation() != "delivery_history", mutation, err)
				}
			}
			if mode != "fallback" {
				_, err := assignedTool(t, sessions["b"], "peer", map[string]any{"action": "receive"})
				journalError(t, err, nil)
				facts := deliveryFacts(t, h)
				journalFailIf(t, len(facts) != 3 || facts[2].Phase != "delivered" || facts[2].Delivery.TaskID != sessions["b"].request.TaskID, facts)
			} else {
				finishPeerSession(sessions["b"])
				fallback := collabReceive(t, f.sessions)
				coordinatorFinishOnCleanup(t, fallback)
				facts := deliveryFacts(t, h)
				journalFailIf(t, len(facts) != 3 || facts[2].Phase != "dispatching" || facts[2].Delivery.Settled, "held return collapsed", facts)
				state, _ = journalRead(t, h.journal)
				accepted := false
				for i, record := range state.Records {
					if n := record.Native; n != nil && n.DeliveryID == approved.ID && n.Phase == "accepted" {
						accepted = n.Physical.TaskID == fallback.request.TaskID && n.Physical.Effects == "unknown" && !n.Physical.Returned
						journalError(t, checkpointValidateNative(record, state.Records[:i], state.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), nil)
						copy := *n
						copy.Physical.Epoch++
						journalFailIf(t, checkpointDeliveryNative(&copy, state.Records[:i]), "wrong native epoch bound")
					}
				}
				journalFailIf(t, !accepted, "accepted prefix missing")
				finishPeerSession(fallback)
				collabEventually(t, func() bool { return len(deliveryFacts(t, h)) == 4 })
				last := deliveryFacts(t, h)[3]
				journalFailIf(t, last.Phase != "completed" || last.Delivery.TaskID != fallback.request.TaskID || !last.Delivery.Settled, last)
			}
			state, _ = journalRead(t, h.journal)
			for _, record := range state.Records {
				journalFailIf(t, mode != "fallback" && record.Native != nil && record.Native.DeliveryID == approved.ID, "inbox invented native work")
			}
			tight := nativeDocument(t, h)
			tight.Journal.Options.MaxValidationBytes = 1
			_, err := checkpointDecodeDocument(documentJSON(t, tight), checkpointReadLimits{})
			journalError(t, err, errCheckpointLimit)
			_, err = checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{})
			journalError(t, err, nil)
			raw, _ := json.Marshal(state)
			journalFailIf(t, strings.Contains(string(raw), "private message") || strings.Contains(string(raw), "private redirected message"), "content-off leaked")
		})
	}
}
func TestCheckpointDeliveryApprovalReservationIsAtomic(t *testing.T) {
	t.Parallel()
	f, sessions := deliveryFixture(t)
	d := deliveryDecision(t, f, sessions, "approve")
	h := f.h
	h.mu.Lock()
	defer h.mu.Unlock()
	j := h.journal
	j.mu.Lock()
	limit := j.snapshot.Options.MaxReservations
	j.snapshot.Options.MaxReservations = uint64(len(j.reservations)) + 1
	j.mu.Unlock()
	before, rows := journalRead(t, j)
	peerBefore := h.peerSnapshotLocked()
	d.Revision = h.peerRevisionLocked()
	route := h.peers.byID[d.ProposalID]
	plan, err := h.peerPrepareLocked(route, d, h.peers.groups)
	journalError(t, err, nil)
	c := h.leases["b"].agent.c
	c.mu.Lock()
	done := make(chan error, 1)
	go func() { done <- h.checkpointPeerCommitLocked(route, d, plan) }()
	select {
	case err = <-done:
		c.mu.Unlock()
	case <-time.After(time.Second):
		c.mu.Unlock()
		collabReceive(t, done)
		t.Fatal("peer journal batch acquired a controller lock")
	}
	after, next := journalRead(t, j)
	journalFailIf(t, !errors.Is(err, ErrCheckpointLimit) || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next) || !reflect.DeepEqual(peerBefore, h.peerSnapshotLocked()), "partial approval", err)
	j.mu.Lock()
	j.snapshot.Options.MaxReservations = limit
	j.mu.Unlock()
	before, rows = journalRead(t, j)
	plan.prepared = []*peerDelivery{h.peerPrepareDeliveryLocked(route, plan, 0, nil)}
	plan.prepared[0].row.Repair = &CoordinatorRepair{RequestID: "unadmitted", RootID: "unadmitted", Attempt: 1, Deadline: route.row.Proposal.Deadline, RootDeadline: route.row.Proposal.Deadline}
	batch, err := j.beginBatch()
	journalError(t, err, nil)
	err = h.checkpointRoutingLocked(batch.draft, route, d, CoordinatorRevision{Peer: d.Revision}, CoordinatorRevision{Peer: d.Revision}, nil, nil, &plan, nil)
	last := batch.draft.snapshot.Records[len(batch.draft.snapshot.Records)-1]
	batch.abort()
	after, next = journalRead(t, j)
	journalFailIf(t, !errors.Is(err, ErrCheckpointInvalid) || last.PeerDecision == nil || last.PeerDecision.ID != d.ID || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next) || !reflect.DeepEqual(peerBefore, h.peerSnapshotLocked()), "failed delivery staging published its decision", err)
}

func deliveryAssertRepair(t *testing.T, h *Collaboration, requestID, phase string) {
	t.Helper()
	state, _ := journalRead(t, h.journal)
	var last *checkpointDeliveryEvent
	for _, record := range state.Records {
		if v := record.DeliveryEvent; v != nil && v.Repair != nil && v.Repair.RequestID == requestID {
			last = v
		}
	}
	journalFailIf(t, last == nil || last.Phase != phase || !checkpointDeliveryAuthorization(*last, state.Records), "repair lost its approval", last)
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, h)), checkpointReadLimits{})
	journalError(t, err, nil)
	for _, record := range state.Records {
		if p := record.PeerDecision; p != nil && p.ID == last.Delivery.DecisionID {
			journalFailIf(t, p.Request == nil || p.Expected != p.Observed, "repair read-set missing", p)
			if p.Kind == "request_repair" {
				journalFailIf(t, p.RepairRequest == nil || p.RepairRequest.ID != requestID, "guidance request lost", p)
			}
		}
	}
}
func TestCheckpointDeliveryHeldFixtureCleanupBeforeReceive(t *testing.T) {
	t.Parallel()
	var f *assignedFixture
	t.Run("unreceived", func(t *testing.T) {
		var sessions map[string]collaborationToolSession
		f, sessions = deliveryFixture(t, true)
		d := deliveryDecision(t, f, sessions, "approve")
		f.h.mu.Lock()
		f.h.peerDecisionLocked(d)
		f.h.mu.Unlock()
		collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) == 2 })
		finishPeerSession(sessions["b"])
		collabEventually(t, func() bool { return len(f.sessions) == 1 })
	})
	if f == nil {
		return
	}
	finishPeerSession(collabReceive(t, f.sessions))
	collabDone(t, f.h.Done())
}

func TestCheckpointDeliveryStopHoldsOriginalPhysicalOwner(t *testing.T) {
	t.Parallel()
	f, sessions := deliveryFixture(t, true)
	d := deliveryDecision(t, f, sessions, "approve")
	f.h.mu.Lock()
	f.h.peerDecisionLocked(d)
	f.h.mu.Unlock()
	collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) == 2 })
	finishPeerSession(sessions["b"])
	fallback := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, fallback)
	f.cancel()
	collabEventually(t, func() bool { return f.h.Err() != nil })
	last := deliveryFacts(t, f.h)[2]
	journalFailIf(t, last.Phase != "dispatching" || last.Delivery.Settled, "stop fabricated return", last)
	select {
	case <-f.h.Done():
		t.Fatal("original physical owner ended before return")
	default:
	}
	finishPeerSession(fallback)
	collabDone(t, f.h.Done())
	last = deliveryFacts(t, f.h)[3]
	journalFailIf(t, last.Phase != "cancelled" || last.Delivery.TaskID != fallback.request.TaskID || !last.Delivery.Settled, last)
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalError(t, err, nil)

	document := nativeDocument(t, f.h)
	journalFailIf(t, document.Journal.ValidationReserved != 0, "terminal validation still reserved")
	boundary := document.Journal.ValidationUsed
	for _, limit := range []uint64{boundary - 1, boundary} {
		for _, artifact := range []bool{false, true} {
			candidate, reader := document, checkpointReadLimits{}
			if artifact {
				candidate.Journal.Options.MaxValidationBytes = limit
			} else {
				reader.MaxValidationBytes = limit
			}
			_, err := checkpointDecodeDocument(documentJSON(t, candidate), reader)
			if limit == boundary {
				journalError(t, err, nil)
			} else {
				journalError(t, err, errCheckpointLimit)
			}
		}
	}
}

func TestCheckpointDeliveryProtectedTerminalCapacity(t *testing.T) {
	t.Parallel()
	f, sessions := deliveryFixture(t)
	d := deliveryDecision(t, f, sessions, "approve")
	finishPeerSession(sessions["a"])
	collabEventually(t, func() bool {
		state, _ := journalRead(t, f.h.journal)
		for _, record := range state.Records {
			if n := record.Native; n != nil && n.Physical.TaskID == sessions["a"].request.TaskID && n.Phase == "waited" {
				for _, r := range state.Reservations {
					if r.ID == record.ReservationID {
						return r.Normal == (checkpointJournalBudget{}) && r.Terminal == (checkpointJournalBudget{})
					}
				}
			}
		}
		return false
	})
	h := f.h
	h.mu.Lock()
	defer h.mu.Unlock()
	route := h.peers.byID[d.ProposalID]
	plan, err := h.peerPrepareLocked(route, d, h.peers.groups)
	journalError(t, err, nil)
	b, err := h.journal.beginBatch()
	journalError(t, err, nil)
	defer b.abort()
	j := b.draft
	shadow := &Collaboration{id: h.id, journal: j, checkpointOwners: h.checkpointOwners}
	journalError(t, shadow.checkpointRoutingLocked(j, route, d, CoordinatorRevision{Peer: d.Revision}, CoordinatorRevision{Peer: d.Revision}, nil, nil, &plan, nil), nil)
	for batch := range 146 {
		rows := make([]checkpointStateRecord, 16)
		for i := range rows {
			name := fmt.Sprintf("%0256d", batch*len(rows)+i)
			rows[i] = checkpointStateRecord{Kind: "group", ID: name, Group: &checkpointGroupRecord{Name: name, Revision: 1}}
		}
		id, err := shadow.checkpointReserve("capability", 1, 1, uint64(len(rows)))
		var exhausted *checkpointError
		if errors.As(err, &exhausted) && errors.Is(err, ErrCheckpointLimit) && exhausted.Operation() == "journal_capacity" {
			break // Original proposal terminal credit remains protected too.
		}
		journalError(t, err, nil)
		journalError(t, shadow.checkpointCommitLocked(id, "capability", true, true, rows...), nil)
	}
	o := plan.prepared[0].checkpoint
	v := o.row
	v.Phase, v.Delivery.State, v.Delivery.Settled = "cancelled", "cancelled", true
	record := checkpointJournalRecord{ID: newID(), TransactionID: newID(), Owner: "peer", Kind: "peer_delivery", Mutation: "physical", Disposition: "observed", Terminal: true, Before: j.snapshot.Position, DeliveryEvent: &v, Error: v.Error}
	stage := journalStage(t, j, o.reservation, record)
	journalFailIf(t, stage.validation <= 2*j.snapshot.Options.MaxBytes+j.snapshot.Options.MaxRecordBytes, "fixture fits old allowance", stage.validation)
	j.snapshot.ValidationUsed = j.snapshot.Options.MaxValidationBytes - j.snapshot.ValidationReserved
	journalError(t, checkpointAppendDelivery(j, o.reservation, v), nil)
}
