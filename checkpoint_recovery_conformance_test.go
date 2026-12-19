package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"
)

// Use a real source with an accepted native operation, then discard its later
// completion. Every test begins with historical uncertainty and fresh agents.
func recoveryProofFixture(t *testing.T, options CheckpointCollaborationOptions, backend Backend, configure func(*Options)) (*Collaboration, *Agent) {
	t.Helper()
	old, _, _ := dispositionFixture(t, false, nil)
	source := old.Snapshot().Recovery.Source
	collabClose(t, old)
	if options.WorkOwnership == nil {
		options.WorkOwnership = &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}
	}
	r, req, _ := resumeCandidatesConfigured(t, source, options, false, backend, configure)
	req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err := r.Resume(context.Background(), req)
	journalError(t, err, nil)
	return r.owner.core, req.Bindings[0].Agent
}

func recoveryProofFresh(t *testing.T, h *Collaboration) {
	t.Helper()
	_, err := h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "settle"))
	journalError(t, err, nil)
	_, err = h.ApplyWorkTransaction(context.Background(), continuationTransaction(t, h, "fresh"))
	journalError(t, err, nil)
}

func recoveryProofDrainClosed[T any](t *testing.T, output <-chan T) {
	t.Helper()
	timer := time.NewTimer(collabTestWait)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-output:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("SDK output did not close after Done")
		}
	}
}

func TestCheckpointRecoveryLaterDurabilityIsExplicit(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{"success", "write", "directory-sync", "lost-receipt"} {
		t.Run(fault, func(t *testing.T) {
			h, agent := recoveryProofFixture(t, CheckpointCollaborationOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Accounting: partialLimitAccounting()}, errors.New("fresh partial failure")
			}), nil)
			first, err := h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{StoreID: "recovery-proof"})
			journalError(t, err, nil)
			files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
			store := checkpointPublicFaultStore(t, files)
			_, err = store.Commit(context.Background(), first)
			journalError(t, err, nil)
			recoveryProofFresh(t, h)
			collabReceive(t, h.Outcomes())
			// Reconciliation and fresh execution have performed no store writes.
			journalFailIf(t, !bytes.Equal(files.data, first.Bytes()), "recovery wrote through to store")
			next, err := h.CaptureCheckpointWithOptions(context.Background(), CheckpointCaptureOptions{Parent: first})
			journalError(t, err, nil)
			files.hook = func(op string) error {
				if op == fault {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			receipt, err := store.Commit(context.Background(), next)
			if fault == "write" {
				journalError(t, err, ErrCheckpointIO)
				journalFailIf(t, receipt.Confirmed() || !bytes.Equal(files.data, first.Bytes()), "failed publication changed durable cut")
			} else if fault == "directory-sync" {
				journalError(t, err, ErrCheckpointUnconfirmed)
				checkpointExactReceipt(t, receipt, next, false)
			} else {
				journalError(t, err, nil)
				checkpointExactReceipt(t, receipt, next, true)
			}
			files.hook = nil
			visible, err := ReadCheckpoint(bytes.NewReader(files.data), CheckpointReadLimits{})
			journalError(t, err, nil)
			collabClose(t, h)
			journalFailIf(t, files.closed, "collaboration closed caller-owned store")
			journalFailIf(t, len(agent.c.team.Ledger().Entries()) != 1, "recovery repeated accounting")
			// Losing a success receipt and reopening does not promote visible bytes.
			journalError(t, store.Close(), nil)
			reopened := checkpointPublicFaultStore(t, &checkpointStoreFake{data: files.data, id: files.id})
			state, err := reopened.Snapshot(context.Background())
			journalError(t, err, nil)
			journalFailIf(t, state.Confirmed != nil || state.Pending.ArtifactDigest() != visible.ArtifactDigest(), "reopen fabricated durability")
			var preparation CheckpointPreparation
			paused, prepared, err := preparation.Prepare(context.Background(), CheckpointPreparationRequest{ID: "visible", Source: visible, AllowUnconfirmed: true, Policies: authorityIdentities(t, visible)})
			journalError(t, err, nil)
			t.Cleanup(func() { collabClose(t, paused) })
			confirmed, err := reopened.Confirm(context.Background(), visible.ArtifactDigest())
			journalError(t, err, nil)
			checkpointExactReceipt(t, confirmed, visible, true)
			journalFailIf(t, prepared.Confirmed(), "later store confirmation promoted earlier preparation")
			for _, cut := range []*Checkpoint{first, visible} {
				r, req, calls := resumeCandidatesPrepared(t, cut, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}}, false, nil, nil, func(pr *CheckpointPreparationRequest) {
					pr.Receipt = CheckpointDurabilityReceipt{}
					pr.AllowUnconfirmed = true
				})
				journalFailIf(t, req.Preparation.Confirmed() || req.Preparation.Source().ArtifactDigest() != cut.ArtifactDigest(), "visible source acquired another operation's durability")
				req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err = r.Resume(context.Background(), req)
				journalError(t, err, nil)
				s := r.owner.core.Snapshot()
				journalFailIf(t, s.Recovery.Source.ArtifactDigest() != cut.ArtifactDigest() || calls.Load() != 3, "source changed or historical execution replayed")
				if cut.ArtifactDigest() == first.ArtifactDigest() {
					journalFailIf(t, len(s.Recovery.BlockedWork) != 1 || s.Work[0].Outcome != nil, "earlier cut learned later disposition or completion")
					for _, f := range s.WorkOwnership.Fences {
						journalFailIf(t, f.Disposition != "", "earlier cut learned disposition")
					}
				} else {
					journalFailIf(t, s.Work[0].Outcome == nil || s.Work[0].Outcome.Outcome.Result.Cost.EstimatedUSD != nil || s.Work[0].Outcome.Outcome.Result.Cost.KnownEstimatedUSD == 0, "later cut lost partial failure accounting", s.Work[0].Outcome)
				}
				collabClose(t, r.owner.core)
			}
		})
	}
}

func TestCheckpointRecoveryCloseJoinsActualNativeAndLedger(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"native", "ledger", "failed-ledger", "external-close"} {
		t.Run(phase, func(t *testing.T) {
			entered, returned := make(chan struct{}), make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(returned) }) }
			// Register barrier cleanup after fixture cleanup, so Fatal never joins
			// a backend or ledger mutex which this test still owns.
			path := filepath.Join(t.TempDir(), "spending.jsonl")
			ledger, err := OpenLedger(path)
			journalError(t, err, nil)
			t.Cleanup(func() { _ = ledger.Close() })
			h, agent := recoveryProofFixture(t, CheckpointCollaborationOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-returned // Physical execution ignores cancellation deliberately.
				return Response{Accounting: partialLimitAccounting()}, nil
			}), func(o *Options) { o.Ledger = ledger })
			locked := false
			unlock := func() {
				if locked {
					locked = false
					ledger.mu.Unlock()
				}
			}
			t.Cleanup(func() { finish(); unlock() })
			before := h.Snapshot().WorkOwnership.Fences
			recoveryProofFresh(t, h)
			collabDone(t, entered)
			if phase == "ledger" || phase == "failed-ledger" {
				ledger.mu.Lock()
				locked = true
				if phase == "failed-ledger" {
					journalError(t, ledger.file.Close(), nil) // Actual disk append fails.
				}
				finish()
				collabEventually(t, func() bool {
					for _, n := range nativeObservations(t, h) {
						if n.IntentID == "fresh" && n.Phase == "returned" {
							return true
						}
					}
					return false
				})
			}
			owner := weak.Make(agent)
			closed := make(chan error, 2)
			for range 2 {
				go func() { closed <- h.Close() }()
			}
			collabEventually(t, func() bool { return h.Snapshot().Closed })
			select {
			case <-h.Done():
				t.Fatal("Close passed a physically outstanding local writer")
			default:
			}
			var externalClosed chan error
			if phase == "external-close" {
				externalClosed = make(chan error, 1)
				go func(a *Agent) { externalClosed <- a.Close() }(agent)
				collabEventually(t, func() bool { return agent.Status().Closed })
			}
			agent = nil
			runtime.GC()
			retained := owner.Value()
			journalFailIf(t, retained == nil, "SDK lost borrowed Agent during native/ledger return")
			retained.c.mu.Lock()
			agentClosed := retained.c.closed
			retained.c.mu.Unlock()
			journalFailIf(t, phase != "external-close" && agentClosed, "borrowed Agent finalized while writer outstanding")
			finish()
			unlock()
			collabReceive(t, closed)
			collabReceive(t, closed)
			collabDone(t, h.Done())
			if externalClosed != nil {
				collabReceive(t, externalClosed)
			}
			recoveryProofDrainClosed(t, h.Outcomes())
			recoveryProofDrainClosed(t, h.Admissions())
			recoveryProofDrainClosed(t, h.Events())
			entries := ledger.Entries()
			journalFailIf(t, ledger.closed, "collaboration closed caller-owned ledger")
			journalFailIf(t, len(entries) != 1 || entries[0].AgentID != retained.c.id || entries[0].WorkID != "original" || entries[0].RunID != retained.c.team.RunID(), "fresh ledger identity changed", entries)
			filtered := ledger.SummaryFor(SpendingFilter{RunID: retained.c.team.RunID(), AgentID: retained.c.id})
			journalFailIf(t, filtered.Tasks != 1 || filtered.UnknownTasks != 1 || filtered.KnownEstimatedUSD == 0 || ledger.SummaryFor(SpendingFilter{RunID: "another-run"}).Tasks != 0, "run filtering/partial accounting changed", filtered)
			last := nativeLast(t, h)
			var money *checkpointMoneyRecord
			for _, n := range nativeObservations(t, h) {
				if n.IntentID == "fresh" && n.Money != nil {
					money = n.Money
				}
			}
			want := "confirmed"
			if phase == "failed-ledger" {
				want = "failed"
			}
			journalFailIf(t, money == nil || money.LedgerPersistence != want || !last.Physical.Settled, "ledger durability collapsed into native settlement", last)
			// Historical physical uncertainty survives Done and remains distinct
			// from the fresh local task which Close has actually joined.
			s := h.Snapshot()
			journalFailIf(t, len(s.WorkOwnership.Fences) < len(before), "historical uncertainty lost at shutdown")
			for _, f := range s.WorkOwnership.Fences {
				if f.Recovery != nil {
					journalFailIf(t, f.PhysicalSettled, "host disposition invented historical physical return")
				}
			}
			cut := capturedCheckpoint(t, h)
			store := checkpointPublicFaultStore(t, &checkpointStoreFake{id: checkpointFileIdentity{1, 1}})
			durable, err := store.Commit(context.Background(), cut)
			journalError(t, err, nil)
			checkpointExactReceipt(t, durable, cut, true)
			_ = ledger.Close()
			reloaded, err := OpenLedger(path)
			journalError(t, err, nil)
			defer reloaded.Close()
			count := 1
			if phase == "failed-ledger" {
				count = 0
			}
			journalFailIf(t, len(reloaded.Entries()) != count, "checkpoint changed ledger reload", reloaded.Entries())
			if phase != "external-close" {
				ctx, cancel := context.WithTimeout(context.Background(), collabTestWait)
				defer cancel()
				task, err := retained.Message(context.Background(), "caller still owns the Agent")
				journalError(t, err, nil)
				_, _ = task.Wait(ctx)
			}
		})
	}
}

func TestCheckpointRecoveryAbandonedOutputsAndInputOwnership(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"nil", "closed", "overflow"} {
		t.Run(mode, func(t *testing.T) {
			input, control := make(chan Work, 4), make(chan CollaborationControl, 1)
			options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Work: input, Control: control, OutcomeCapacity: 1, AdmissionCapacity: 1, EventCapacity: 1}}
			if mode == "nil" {
				options.Work = nil
			} else if mode == "closed" {
				close(input)
			}
			h, agent := recoveryProofFixture(t, options, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), nil)
			marker := filepath.Join(agent.Directory(), "caller-data")
			journalError(t, os.WriteFile(marker, []byte("retain"), 0600), nil)
			if mode == "overflow" {
				for _, id := range []string{"one", "two", "three"} {
					input <- Work{ID: id, Assignee: "alice", Goal: "fresh independent work"}
				}
			} else if mode == "nil" {
				go func() { _ = h.Close() }()
			}
			collabDone(t, h.Done())
			if mode == "overflow" {
				journalError(t, h.Err(), ErrCollaborationOverflow)
			}
			journalFailIf(t, len(h.Snapshot().Recovery.BlockedWork) != 1, "shutdown erased historical blocked work")
			recoveryProofDrainClosed(t, h.Admissions())
			recoveryProofDrainClosed(t, h.Outcomes())
			recoveryProofDrainClosed(t, h.Events())
			capturedCheckpoint(t, h)
			control <- CollaborationControl{} // SDK never closes caller inputs.
			close(control)
			if mode != "closed" {
				select {
				case input <- Work{}:
				default:
				}
				close(input)
			}
			agent.c.mu.Lock()
			closed := agent.c.closed
			agent.c.mu.Unlock()
			journalFailIf(t, closed, "recovery shutdown closed borrowed Agent")
			data, err := os.ReadFile(marker)
			journalError(t, err, nil)
			journalFailIf(t, string(data) != "retain", "recovery shutdown changed borrowed workspace")
		})
	}
}

func TestCheckpointRecoveryBoundNormalization(t *testing.T) {
	t.Parallel()
	// All unsigned journal/content bounds reject overflowing input. There is no
	// negative representation for these APIs; signed request bounds follow below.
	for _, tc := range []struct {
		field string
		max   uint64
	}{
		{"MaxEntries", 1 << 20}, {"MaxBytes", 1 << 30}, {"MaxHistory", 1 << 24}, {"MaxPhysical", 1 << 20},
		{"MaxReservations", 1 << 20}, {"MaxRecordBytes", 1 << 30}, {"MaxRecordHistory", 1 << 24}, {"MaxValidationBytes", 1 << 40},
	} {
		for _, n := range []uint64{0, tc.max - 1, tc.max, tc.max + 1, ^uint64(0)} {
			t.Run(fmt.Sprint(tc.field, "/", n), func(t *testing.T) {
				o := checkpointJournalOptions{MaxBytes: 1 << 30, MaxHistory: 1 << 24}
				reflect.ValueOf(&o).Elem().FieldByName(tc.field).SetUint(n)
				normalized, err := o.normalized()
				journalFailIf(t, (err == nil) != (n <= tc.max), "journal bound", err)
				if err == nil {
					journalFailIf(t, reflect.ValueOf(normalized).FieldByName(tc.field).Uint() == 0, "zero did not normalize")
				}
			})
		}
	}
	for _, field := range []string{"WorkMessages", "Reports", "Metadata", "Handoff"} {
		for _, tc := range []struct {
			field string
			max   uint64
		}{{"MaxBytes", 16 << 20}, {"MaxFields", 65536}, {"MaxDepth", 64}} {
			for _, n := range []uint64{0, tc.max - 1, tc.max, tc.max + 1, ^uint64(0)} {
				o := checkpointContentConfiguration{}
				reflect.ValueOf(&o).Elem().FieldByName(field).FieldByName(tc.field).SetUint(n)
				_, err := o.normalized()
				journalFailIf(t, (err == nil) != (n <= tc.max), "content bound", field, tc.field, n, err)
			}
		}
	}
	for _, n := range []int{-1, 0, 2, 3, 4, 1024, 1025, int(^uint(0) >> 1)} {
		t.Run(fmt.Sprint("candidate/", n), func(t *testing.T) {
			f := newReservationFixture(t, false, false) // Three actual started candidates.
			f.req.MaxBindings = n
			r, err := f.p.ReserveCandidates(context.Background(), f.req)
			if n == 0 || n >= 3 && n <= 1024 {
				journalError(t, err, nil)
				t.Cleanup(func() { _ = r.Close() })
				ctx, cancel := context.WithTimeout(context.Background(), collabTestWait)
				defer cancel()
				journalError(t, r.Wait(ctx), nil)
			} else {
				journalFailIf(t, err == nil || r != nil || !reflect.DeepEqual(reservationGates(f), []bool{false, false, false}), "candidate failure leaked reservation", err)
			}
		})
	}
}

func TestCheckpointRecoveryDispositionAndContentExactBounds(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{"effects", "operations", "text"} {
		for _, delta := range []int{-1, 0, 1} {
			d := CheckpointDisposition{Target: CheckpointRecoveryTarget{CheckpointID: "12345678"}, Outcome: "settled"}
			d.Target.Operations = []CheckpointRecoveryReference{{Kind: "native", ID: "task", Version: 1}}
			maxEffects, maxText := 2, 1024
			v := []CheckpointDisposition{d}
			switch dimension {
			case "effects":
				v = []CheckpointDisposition{d, d}
				maxEffects += delta
			case "operations":
				v[0].Target.Operations = append(v[0].Target.Operations, v[0].Target.Operations[0])
				maxEffects += delta
			case "text":
				maxText = len(d.Target.CheckpointID) + len(d.Target.Operations[0].Kind) + len(d.Target.Operations[0].ID) + delta
			}
			journalFailIf(t, checkpointDispositionsBounded(v, maxEffects, maxText) != (delta >= 0), "disposition boundary", dimension, delta)
		}
	}
	for _, category := range []string{"work_messages", "reports", "handoff"} {
		for _, n := range []int{7, 8, 9} {
			c, err := (checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{category}}, WorkMessages: checkpointContentBounds{MaxBytes: 8}, Reports: checkpointContentBounds{MaxBytes: 8}, Handoff: checkpointContentBounds{MaxBytes: 8}}).normalized()
			journalError(t, err, nil)
			_, err = checkpointProjectText(c, category, strings.Repeat("x", n), nil, true, true)
			journalFailIf(t, (err == nil) != (n <= 8), "content exact byte bound", category, n, err)
		}
	}
}

func TestCheckpointRecoveryOutputAllocationUsesOriginalCeilings(t *testing.T) {
	t.Parallel()
	old, _, _ := dispositionFixture(t, false, nil)
	source := old.Snapshot().Recovery.Source
	collabClose(t, old)
	for _, n := range []int{-1, 0, 1, 31, 32, 33, int(^uint(0) >> 1)} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{AdmissionCapacity: n, OutcomeCapacity: n, EventCapacity: n, WorkOwnership: &WorkOwnershipOptions{}}}
			pr := preparationRequest(t, source)
			pr.Policies = authorityIdentities(t, source)
			var p CheckpointPreparation
			h, _, err := p.PrepareRecovery(context.Background(), pr, NewCheckpointRecoveryConfiguration(options, SupervisorOptions{}))
			if n < 0 {
				journalFailIf(t, err == nil || h != nil || p.core != nil, "negative capacity allocated")
				return
			}
			journalError(t, err, nil)
			t.Cleanup(func() { collabClose(t, h) })
			want, events := n, n
			if n == 0 {
				want, events = 32, 128
			}
			journalFailIf(t, cap(h.Admissions()) != min(want, 32) || cap(h.Outcomes()) != min(want, 32) || cap(h.Events()) != min(events, 128), "output capacity widened or lost default")
		})
	}
	for _, n := range []int{(1 << 20) - 1, 1 << 20, (1 << 20) + 1, int(^uint(0) >> 1)} {
		o := collaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{ProposalCapacity: n}}}
		d, err := checkpointDecodeDocument(source.Payload(), checkpointReadLimits{})
		journalError(t, err, nil)
		err = checkpointRecoveryAllocationBounds(&o, &SupervisorOptions{}, d)
		journalFailIf(t, (err == nil) != (n <= 1<<20), "absent optional owner capacity bound", n, err)
		if n > 1<<20 {
			var p CheckpointPreparation
			pr := preparationRequest(t, source)
			pr.Policies = authorityIdentities(t, source)
			h, receipt, err := p.PrepareRecovery(context.Background(), pr, NewCheckpointRecoveryConfiguration(CheckpointCollaborationOptions{CollaborationOptions: o.CollaborationOptions}, SupervisorOptions{}))
			journalError(t, err, ErrCheckpointLimit)
			journalFailIf(t, h != nil || p.core != nil || receipt.ID() != "", "overflow allocated optional owner")
		}
	}
}

func TestCheckpointRecoveryLatePolicyRetainsBorrowedOwner(t *testing.T) {
	t.Parallel()
	for _, continuation := range []bool{false, true} {
		t.Run(fmt.Sprint(continuation), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }
			h, agent := recoveryProofFixture(t, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: func(_ context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
				if (tx.Continuation != nil) == continuation {
					close(entered)
					<-release
				}
				return nil
			}}}}, nil, nil)
			t.Cleanup(finish)
			owner := weak.Make(agent)
			agent = nil // Only SDK owners retain the real handle.
			tx := dispositionTransaction(t, h, "held-policy")
			if continuation {
				_, err := h.ApplyWorkTransaction(context.Background(), tx)
				journalError(t, err, nil)
				tx = continuationTransaction(t, h, "held-fresh-policy")
			}
			done := make(chan error, 1)
			go func() { _, err := h.ApplyWorkTransaction(context.Background(), tx); done <- err }()
			collabDone(t, entered)
			closed := make(chan error, 1)
			go func() { closed <- h.Close() }()
			collabEventually(t, func() bool { return h.Snapshot().Closed })
			runtime.GC()
			retained := owner.Value()
			journalFailIf(t, retained == nil || retained.Status().Closed || retained.Status().Running != 0, "policy lost borrowed owner or acquired a native slot")
			select {
			case <-h.Done():
				t.Fatal("Close passed physically outstanding host policy")
			default:
			}
			finish()
			journalFailIf(t, collabReceive(t, done) == nil, "cancelled policy committed")
			collabReceive(t, closed)
			journalFailIf(t, len(retained.Results()) != 0 || len(h.Snapshot().Recovery.BlockedWork) != 1, "late policy ran or erased historical work")
			capturedCheckpoint(t, h)
		})
	}
}

func TestCheckpointRecoveryPreparationExactMetadataBounds(t *testing.T) {
	t.Parallel()
	source := preparationSource(t, documentFixture(t, 2))
	for _, n := range []int{-1, 0, 1, (16 << 20) + 1, int(^uint(0) >> 1)} {
		var p CheckpointPreparation
		h, receipt, err := p.Prepare(context.Background(), CheckpointPreparationRequest{ID: "bounds", Source: source, AllowUnconfirmed: true, Limits: CheckpointPreparationLimits{MaxRequestBytes: n}})
		if n == 0 {
			journalError(t, err, nil)
			journalFailIf(t, receipt.Confirmed(), "default preparation fabricated durability")
			collabClose(t, h)
		} else {
			journalFailIf(t, err == nil || h != nil || p.core != nil || receipt.ID() != "", "bad request allocated", n, err)
		}
	}
	l, err := (checkpointReadLimits{}).normalized()
	journalError(t, err, nil)
	limits := CheckpointPreparationLimits{MaxBindings: 32, MaxRequestBytes: 1024, ReadLimits: CheckpointReadLimits(l)}
	// MaxRequestBytes is itself part of the bounded metadata. Find its fixed
	// encoded width, then exercise below/equal/above through the public operation.
	for range 3 {
		raw, err := json.Marshal(checkpointPreparationIdentity{ID: "bounds", ArtifactDigest: source.ArtifactDigest(), AllowUnconfirmed: true, Limits: limits})
		journalError(t, err, nil)
		limits.MaxRequestBytes = len(raw)
	}
	for _, delta := range []int{-1, 0, 1} {
		var p CheckpointPreparation
		current := limits
		current.MaxRequestBytes += delta
		h, receipt, err := p.Prepare(context.Background(), CheckpointPreparationRequest{ID: "bounds", Source: source, AllowUnconfirmed: true, Limits: current})
		if delta < 0 {
			journalError(t, err, ErrCheckpointLimit)
			journalFailIf(t, h != nil || receipt.ID() != "" || p.core != nil, "overflow lost its failure receipt")
		} else {
			journalError(t, err, nil)
			collabClose(t, h)
		}
	}
}

func TestCheckpointRecoveryFreshFinancialValuations(t *testing.T) {
	t.Parallel()
	for _, policy := range []UnknownCostPolicy{DenyUnknownCost, ReserveUnknownCost} {
		for _, valuation := range []SpendingValuation{EstimatedValuation, ReportedValuation} {
			for _, kind := range []string{"known", "partial", "unknown", "backend", "schema", "overshoot"} {
				t.Run(string(policy)+"/"+string(valuation)+"/"+kind, func(t *testing.T) {
					h, agent := recoveryProofFixture(t, CheckpointCollaborationOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
						r := Response{Text: "fresh", Accounting: testAccounting()}
						r.Accounting.ReportedUSD = USD(.5)
						if kind == "partial" {
							r.Accounting = partialLimitAccounting()
						} else if kind == "unknown" {
							r.Accounting = nil
						} else if kind == "overshoot" {
							r.Accounting.ReportedUSD = USD(20)
							r.Accounting.Usage = json.RawMessage(`{"input_tokens":10000000,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0}`)
						}
						if kind == "backend" {
							return r, errors.New("backend failed after usage")
						}
						return r, nil
					}), func(o *Options) {
						limit := SpendingLimit{LimitUSD: 10, ReservationUSD: 1, Valuation: valuation, UnknownCost: policy}
						o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}
						if kind == "schema" {
							cfg := o.Agents["same"]
							cfg.OutputSchema = map[string]any{"type": "object"}
							o.Agents["same"] = cfg
						}
					})
					recoveryProofFresh(t, h)
					out := collabReceive(t, h.Outcomes())
					rows := agent.c.team.Ledger().Entries()
					journalFailIf(t, len(rows) != 1 || !reflect.DeepEqual(rows[0], out.Outcome.Result.Cost) || rows[0].AgentID != agent.c.id || rows[0].WorkID != "original", "fresh accepted task lost financial attribution", rows)
					if kind == "known" {
						closeEnough(t, rows[0].EstimatedUSD, (85*2+10*.2+5*3+20*10)/1e6)
						closeEnough(t, rows[0].ReportedUSD, .5)
					}
					if kind == "overshoot" {
						closeEnough(t, rows[0].EstimatedUSD, 20)
						closeEnough(t, rows[0].ReportedUSD, 20)
					}
					if kind == "schema" || kind == "backend" {
						journalFailIf(t, out.Outcome.Err == nil, "incurred failure not retained", kind)
					}
					eligibility, err := agent.c.team.SpendingEligibility("same")
					journalError(t, err, nil)
					if kind == "overshoot" {
						journalFailIf(t, eligibility.Eligible || !errors.Is(eligibility.Reason, ErrBudgetExhausted), "overshoot restored admission")
					}
					selected, known := rows[0].EstimatedUSD, rows[0].KnownEstimatedUSD
					if valuation == ReportedValuation {
						selected, known = rows[0].ReportedUSD, 0
						if selected != nil {
							known = *selected
						}
					}
					for _, a := range []*SpendingAllowance{eligibility.Run, eligibility.NamedAgent} {
						journalFailIf(t, a == nil || a.KnownSpentUSD != known || a.ReservedUSD != 0 || (a.SpentUSD == nil) != (selected == nil), "recovery switched valuation or lost settlement", a)
						if selected == nil {
							journalFailIf(t, a.UnknownTasks != 1 || policy == DenyUnknownCost && !errors.Is(eligibility.Reason, ErrBudgetUnknownCost) || policy == ReserveUnknownCost && a.RetainedUSD != max(0, 1-known), "unknown policy changed", a)
						}
					}
					capturedCheckpoint(t, h)
				})
			}
		}
	}
}

func TestCheckpointRecoveryLegacyTaskEvidenceRequiresExactUniqueSlot(t *testing.T) {
	t.Parallel()
	n := checkpointNativeRecord{Physical: checkpointPhysicalRecord{WorkID: "work", AssignmentID: "slot", Epoch: 2, Participant: "alias", AgentID: "original", TaskID: "task", Accepted: true}}
	key := checkpointNativeBinding(n.Physical)
	for _, kind := range []string{"same", "epoch", "agent", "work", "delivery", "ping", "supervisor", "conflict"} {
		t.Run(kind, func(t *testing.T) {
			other := n
			other.Physical.TaskID = "another-task"
			switch kind {
			case "same":
				other = n
			case "epoch":
				other.Physical.Epoch++
			case "agent":
				other.Physical.AgentID = "rebound"
			case "work":
				other.Physical.WorkID = "other"
			case "delivery":
				other.DeliveryID = "routed-child"
			case "ping":
				other.Liveness = &checkpointLivenessNative{}
			case "supervisor":
				other.Supervisor = &checkpointRecipient{}
			}
			got := checkpointRecoveryLegacyTasks([]checkpointHistoryObservation{{Native: &n}, {Native: &other}, {Native: &n}})[key]
			want := "task"
			if kind == "conflict" {
				want = ""
			}
			journalFailIf(t, got != want, "primary task borrowed child/stale/ambiguous attribution", kind, got)
		})
	}
}

func TestCheckpointRecoveryReservationCapacityBoundaries(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"Entries", "Bytes", "History", "Physical"} {
		for _, delta := range []int64{-1, 0, 1} {
			j := journalFixture(t, nil)
			normal := checkpointJournalBudget{Entries: 1, Bytes: 1024, History: 1, Physical: 1}
			terminal := normal
			total := uint64(2)
			if field == "Bytes" {
				total = 2048
				j.snapshot.Options.MaxRecordBytes = 1024
			}
			if field == "History" {
				j.snapshot.Options.MaxRecordHistory = 1
			}
			reflect.ValueOf(&j.snapshot.Options).Elem().FieldByName("Max" + field).SetUint(uint64(int64(total) + delta))
			before := j.snapshot
			id, err := j.reserve("work", normal, terminal)
			if delta < 0 {
				journalError(t, err, ErrCheckpointLimit)
				journalFailIf(t, id != "" || !reflect.DeepEqual(before, j.snapshot) || len(j.reservations) != 0, "failed capacity reservation mutated owner", field)
			} else {
				journalError(t, err, nil)
				journalError(t, j.cancel(id), nil)
				journalFailIf(t, j.snapshot.Reserved != (checkpointJournalBudget{}), "capacity refund lost", field)
			}
		}
	}
	for _, limit := range []uint64{5, 6, 7} {
		t.Run(fmt.Sprint("callback/", limit), func(t *testing.T) {
			called := false
			h, _, _, input, sessions := callbackFixture(t, false, true, &CheckpointJournalOptions{MaxReservations: limit}, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				called = true
				return nil, nil
			}))
			s := submitToolWork(t, h, input, sessions, "work")
			coordinatorFinishOnCleanup(t, s)
			_, err := assignedTool(t, s, "report", map[string]any{"text": "bounded"})
			if limit == 5 {
				journalError(t, err, ErrCheckpointLimit)
			} else {
				journalError(t, err, nil)
			}
			journalFailIf(t, called != (limit >= 6), "callback entry crossed unreserved bound")
			finishToolWork(t, h, s)
			close(input)
			collabDone(t, h.Done())
			capturedCheckpoint(t, h)
		})
	}
}
