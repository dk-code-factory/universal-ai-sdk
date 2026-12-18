package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func checkpointReplacementReenter(h *Collaboration, timeout time.Duration) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	// Bound the callback-under-lock regression before the synchronous snapshots.
	// A concurrent holder can release the mutex while this guard retries.
	for !h.mu.TryLock() {
		select {
		case <-deadline.C:
			return context.DeadlineExceeded
		case <-tick.C:
		}
	}
	h.mu.Unlock()
	_ = h.Snapshot()
	_ = h.ReplacementSnapshot()
	return nil
}

func checkpointReplacementFixture(t *testing.T, content bool, bounds ...uint64) *assignedFixture {
	t.Helper()
	input := make(chan AssignedWork, 8)
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{MaxValidationBytes: 4 << 30}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{RequestCapacity: 32, ResultCapacity: 32}, Participants: &ParticipantOptions{}}}
	if len(bounds) > 0 {
		opts.Journal.Content.Handoff.MaxBytes = bounds[0]
	}
	ownershipOptions(&opts.CollaborationOptions)
	if content {
		opts.Journal.Content.Policy.Categories = []string{"handoff", "work_messages"}
	}
	f := newPipelineAssignedFixture(t, true, 1, opts, nil)
	f.input = input
	return f
}
func checkpointReplacementFacts(t *testing.T, h *Collaboration) (checkpointJournalSnapshot, []checkpointReplacementObservation) {
	t.Helper()
	s, _, _ := runtimeJournalState(t, h)
	out := []checkpointReplacementObservation{}
	for i, r := range s.Records {
		if r.ReplacementPreparation != nil {
			journalError(t, checkpointValidateReplacementPreparation(r, s.Records[:i], s.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), nil)
			out = append(out, *r.ReplacementPreparation)
		}
	}
	return s, out
}
func TestCheckpointReplacementHandoffAndOriginalIdentity(t *testing.T) {
	for _, mode := range []string{"off", "approved", "reject", "reject_escaped", "reject_nul", "factory_error", "validator_error", "content_limit", "factory_locked", "validator_locked"} {
		t.Run(mode, func(t *testing.T) {
			bound := uint64(0)
			if mode == "content_limit" {
				bound = 8
			}
			f := checkpointReplacementFixture(t, mode != "off", bound)
			candidate := replacementCandidate(t, f, "a", true)
			var calls atomic.Int32
			reenter := func(locked bool) error {
				if locked {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					return checkpointReplacementReenter(f.h, time.Millisecond)
				}
				return checkpointReplacementReenter(f.h, 5*time.Second)
			}
			err := f.h.EnableReplacements(ReplacementOptions{Factory: func(_ context.Context, p ReplacementPreparation) (*Agent, error) {
				calls.Add(1)
				if err := reenter(mode == "factory_locked"); err != nil {
					return candidate, err
				}
				p.Request.Material.Summary = "mutated callback copy"
				if mode == "factory_error" {
					return candidate, errors.New("private factory error")
				}
				return candidate, nil
			}, Validate: func(_ context.Context, c ReplacementCandidate) error {
				if err := reenter(mode == "validator_locked"); err != nil {
					return err
				}
				if c.Agent != candidate {
					t.Error("wrong candidate")
				}
				c.Preparation.Request.Material.Summary = "mutated validator copy"
				if mode == "validator_error" {
					return errors.New("private validator error")
				}
				return nil
			}})
			journalError(t, err, nil)
			_, _, configuration := runtimeJournalState(t, f.h)
			if runtimeCapacity(configuration, "replacement.requests") != 128 || runtimeTimeout(configuration, "replacement") == 0 {
				t.Fatal("replacement bounds absent")
			}
			req := replacementRequest(t, f.h, "request")
			if mode == "reject_escaped" {
				before, rows, _ := runtimeJournalState(t, f.h)
				f.h.journal.mu.Lock()
				f.h.journal.snapshot.Options.MaxRecordBytes = 4096
				f.h.journal.mu.Unlock()
				_, err := f.h.RequestReplacement(context.Background(), req)
				f.h.journal.mu.Lock()
				f.h.journal.snapshot.Options.MaxRecordBytes = before.Options.MaxRecordBytes
				f.h.journal.mu.Unlock()
				var ce *CheckpointError
				after, next, _ := runtimeJournalState(t, f.h)
				if !errors.As(err, &ce) || ce.Operation() != "replacement_terminal_bytes" || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next) || len(f.h.ReplacementSnapshot()) != 0 {
					t.Fatal("escaped terminal admitted without capacity", err)
				}
				f.h.journal.mu.Lock()
				f.h.journal.snapshot.Options.MaxRecordBytes = 64 << 10
				f.h.journal.mu.Unlock()
			}
			rec, err := f.h.RequestReplacement(context.Background(), req)
			journalError(t, err, nil)
			if strings.HasPrefix(mode, "reject") {
				q := collabReceive(t, f.h.CoordinatorRequests())
				d := CoordinatorDecision{ID: "reject", RequestID: q.ID, ProposalID: req.ID, Kind: "reject", Revision: q.Revision}
				if mode == "reject_nul" {
					before, rows, _ := runtimeJournalState(t, f.h)
					owner := f.h.ReplacementSnapshot()
					d.ID = "a\x00b"
					f.h.coordinatorDecision(d)
					result := coordinatorResultFor(t, f.h, d.ID)
					after, next, _ := runtimeJournalState(t, f.h)
					if result.Applied || !errors.Is(result.Err, ErrParticipantPolicy) || len(after.Records) != len(before.Records)+1 || !reflect.DeepEqual(before.Reserved, after.Reserved) || after.Records[len(after.Records)-1].CoordinatorDecision == nil || after.Records[len(after.Records)-1].CoordinatorDecision.Disposition != "rejected" || !reflect.DeepEqual(rows, next) || !reflect.DeepEqual(owner, f.h.ReplacementSnapshot()) || f.h.Err() != nil {
						t.Fatal("invalid decision changed its owner or lost its rejection audit", result)
					}
					d.ID = "reject"
				}
				if mode == "reject_escaped" {
					d.ID = strings.Repeat("\x01", 256)
					j := f.h.journal
					j.mu.Lock()
					limit := j.snapshot.Options.MaxEntries
					j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
					j.mu.Unlock()
					defer func() { j.mu.Lock(); j.snapshot.Options.MaxEntries = limit; j.mu.Unlock() }()
					f.h.coordinatorDecision(d)
					j.mu.Lock()
					j.snapshot.Options.MaxEntries = limit
					j.mu.Unlock()
				} else {
					f.h.coordinatorDecision(d)
				}
			} else {
				replacementApprove(t, f.h, rec)
			}
			done := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.State == "committed" || r.State == "rejected" })
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.workers == 0 })
			approved := mode == "off" || mode == "approved"
			if done.Applied != approved || strings.HasPrefix(mode, "reject") && calls.Load() != 0 {
				t.Fatal(done, calls.Load())
			}
			if (mode == "factory_locked" || mode == "validator_locked") && !errors.Is(done.Err, context.DeadlineExceeded) {
				t.Fatal("locked callback did not return its guard error", done)
			}
			candidate.c.mu.Lock()
			reserved := candidate.c.forkReserved
			candidate.c.mu.Unlock()
			if reserved {
				t.Fatal("returned callback retained candidate reservation")
			}
			s, facts := checkpointReplacementFacts(t, f.h)
			last := facts[len(facts)-1]
			if mode == "reject_escaped" && (last.Result == nil || last.DecisionID != strings.Repeat("\x01", 256) || last.Result.DecisionID != last.DecisionID || f.h.Err() != nil) {
				t.Fatal("escaped decision lost terminal", last, f.h.Err())
			}
			if last.Phase != "outcome" || last.Result == nil || last.Result.Applied != approved || last.Request.RequestID != rec.Preparation.RequestID || last.Request.OriginalRequestID != req.ID || last.Request.SourceAgentID != req.AgentID || last.Request.Revision != checkpointProjectRevision(req.Revision) || last.Result.DecisionID == "" {
				t.Fatal(last)
			}
			for _, v := range facts {
				if !reflect.DeepEqual(v.Request, last.Request) || v.SourceLease == 0 {
					t.Fatal("request identity drift")
				}
				if v.Phase == "candidate" && (v.ValidationRevision != last.Request.Revision || v.CandidateAgentID != candidate.c.id) {
					t.Fatal(v)
				}
			}
			raw, _ := json.Marshal(s)
			for _, secret := range []string{rec.Preparation.Digest, "mutated callback copy", "mutated validator copy", "private factory error", "private validator error", "inputSchema", "nativeContext"} {
				if bytes.Contains(raw, []byte(secret)) {
					t.Fatal("private capture", secret)
				}
			}
			included := bytes.Contains(raw, []byte("untrusted summary"))
			if included != (mode == "approved") {
				t.Fatal("unapproved or missing content", mode, included)
			}
			if mode == "approved" {
				if last.Result.Material.Text == nil || *last.Result.Material.Text != "untrusted summary" {
					t.Fatal(last)
				}
				req.Material.Summary = "caller changed later"
				_, again := checkpointReplacementFacts(t, f.h)
				if !reflect.DeepEqual(again, facts) {
					t.Fatal("approved evidence changed")
				}
			}
			checkpointPipelineDocument(t, f.h)
			if _, err := f.h.CaptureCheckpoint(context.Background()); !errors.Is(err, ErrCheckpointUnsupported) {
				t.Fatal(err)
			}
			for i, r := range s.Records {
				if v := r.ReplacementPreparation; v != nil {
					forged, _ := checkpointCopyData(r, 1<<20)
					forged.ReplacementPreparation.Request.SourceAgentID = "forged"
					if v.Phase != "admitted" {
						journalError(t, checkpointValidateReplacementPreparation(forged, s.Records[:i], s.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), ErrCheckpointInvalid)
					}
					if v.Phase == "candidate" {
						forged, _ = checkpointCopyData(r, 1<<20)
						forged.ReplacementPreparation.ValidationRevision.Work = "forged"
						journalError(t, checkpointValidateReplacementPreparation(forged, s.Records[:i], s.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), ErrCheckpointInvalid)
					}
				}
			}
		})
	}
}
func TestCheckpointReplacementHeldPhysicalReturn(t *testing.T) {
	for _, held := range []string{"factory", "validator"} {
		t.Run(held, func(t *testing.T) {
			f := checkpointReplacementFixture(t, true)
			candidate := replacementCandidate(t, f, "a", true)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			var validations atomic.Int32
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
				if err := checkpointReplacementReenter(f.h, time.Second); err != nil {
					return candidate, err
				}
				if held == "factory" {
					close(entered)
					<-release
				}
				return candidate, nil
			}, Validate: func(context.Context, ReplacementCandidate) error {
				validations.Add(1)
				if err := checkpointReplacementReenter(f.h, time.Second); err != nil {
					return err
				}
				if held == "validator" {
					close(entered)
					<-release
				}
				return nil
			}}), nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := replacementRequest(t, f.h, "held")
			rec, err := f.h.RequestReplacement(ctx, req)
			journalError(t, err, nil)
			replacementApprove(t, f.h, rec)
			collabDone(t, entered)
			_, before := checkpointReplacementFacts(t, f.h)
			if before[len(before)-1].Phase != held {
				t.Fatal(before)
			}
			// A host wait consumes no native slot: this concurrency-one orchestrator
			// can still submit its first native assignment while that callback is held.
			admitOwnershipWork(t, f, ownershipWork("native", "b"))
			native := collabReceive(t, f.sessions)
			defer finishPeerSession(native)
			cancel()
			replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.State == "cancelled" })
			s, cut := checkpointReplacementFacts(t, f.h)
			last := cut[len(cut)-1]
			if last.Phase != "outcome" || last.Result.State != "cancelled" || last.Result.Validated {
				t.Fatal(last)
			}
			// Exhaust new admission headroom. Original terminal claims remain protected.
			f.h.mu.Lock()
			j := f.h.journal
			j.mu.Lock()
			limit := j.snapshot.Options.MaxEntries
			j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
			j.mu.Unlock()
			f.h.mu.Unlock()
			once.Do(func() { close(release) })
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.workers == 0 })
			_, after := checkpointReplacementFacts(t, f.h)
			tail := after[len(after)-1]
			if tail.Phase != held+"_returned" || tail.CandidateAgentID != candidate.c.id || !reflect.DeepEqual(cut, after[:len(cut)]) {
				t.Fatal(after)
			}
			if held == "factory" && validations.Load() != 0 {
				t.Fatal("late factory invoked validator")
			}
			for _, reservation := range s.Reservations {
				if reservation.Kind == "replacement_"+held && reservation.Terminal.Entries != 1 {
					t.Fatal("missing physical terminal claim")
				}
			}
			f.h.mu.Lock()
			j.mu.Lock()
			j.snapshot.Options.MaxEntries = limit
			j.mu.Unlock()
			f.h.mu.Unlock()
			candidate.c.mu.Lock()
			reserved := candidate.c.forkReserved
			candidate.c.mu.Unlock()
			if reserved {
				t.Fatal("candidate reservation leaked")
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}
func TestCheckpointReplacementAdmissionBoundsAndGraph(t *testing.T) {
	f := checkpointReplacementFixture(t, false)
	var calls atomic.Int32
	journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls.Add(1); return nil, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
	admitOwnershipWork(t, f, ownershipWork("work", "a"))
	native := collabReceive(t, f.sessions)
	defer finishPeerSession(native)
	req := replacementRequest(t, f.h, "bounded")
	rec, err := f.h.RequestReplacement(context.Background(), req)
	journalError(t, err, nil)
	s, rows, _ := runtimeJournalState(t, f.h)
	x, err := checkpointBuildIdentityIndex(rows, s.Options.Content, checkpointReadLimits{MaxRecords: 65536})
	journalError(t, err, nil)
	admitted := s.Records[len(s.Records)-1].ReplacementPreparation
	if admitted == nil || len(admitted.Request.Assignments) != 1 || !checkpointReplacementPreparationGraph(admitted, x) {
		t.Fatal(admitted)
	}
	forged := *admitted
	forged.Request = admitted.Request
	forged.Request.SourceAgentID = "other"
	if checkpointReplacementPreparationGraph(&forged, x) {
		t.Fatal("forged source accepted")
	}
	forged = *admitted
	forged.SourceLease++
	if checkpointReplacementPreparationGraph(&forged, x) {
		t.Fatal("forged lease accepted")
	}
	f.h.mu.Lock()
	j := f.h.journal
	j.mu.Lock()
	limit := j.snapshot.Options.MaxPhysical
	j.snapshot.Options.MaxPhysical = j.snapshot.Used.Physical + j.snapshot.Reserved.Physical
	j.mu.Unlock()
	f.h.mu.Unlock()
	replacementApprove(t, f.h, rec)
	done := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.State == "rejected" })
	if calls.Load() != 0 || done.FactoryReturned {
		t.Fatal("factory ran without terminal capacity")
	}
	f.h.mu.Lock()
	busy := f.h.coordinator.replacements[req.ID].worker
	j.mu.Lock()
	j.snapshot.Options.MaxPhysical = limit
	j.mu.Unlock()
	f.h.mu.Unlock()
	if busy {
		t.Fatal("failed factory admission retained worker")
	}
	_, facts := checkpointReplacementFacts(t, f.h)
	if len(facts) != 2 || facts[1].Result.State != "rejected" {
		t.Fatal(facts)
	}
	// A full request and protected terminal envelope must fit before publication.
	f.h.mu.Lock()
	j.mu.Lock()
	bytesLimit := j.snapshot.Options.MaxRecordBytes
	j.snapshot.Options.MaxRecordBytes = 1024
	j.mu.Unlock()
	f.h.mu.Unlock()
	req = replacementRequest(t, f.h, "large")
	req.Reason = strings.Repeat("private", 256)
	_, err = f.h.RequestReplacement(context.Background(), req)
	if err == nil {
		t.Fatal("oversize request admitted")
	}
	f.h.mu.Lock()
	j.mu.Lock()
	j.snapshot.Options.MaxRecordBytes = bytesLimit
	j.mu.Unlock()
	f.h.mu.Unlock()
	checkpointPipelineDocument(t, f.h)
}
