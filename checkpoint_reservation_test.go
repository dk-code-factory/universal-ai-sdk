package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type reservationFixture struct {
	p       *CheckpointPreparation
	h       *Collaboration
	req     CheckpointReservationRequest
	backend *forkTestBackend
	bridge  *CollaborationBridge
}

func reservationDocument(t *testing.T, n int, supervisor bool) checkpointStateDocument {
	t.Helper()
	d := documentFixture(t, n+2)
	d.Features = checkpointRoleFeatures()
	for i := 2; i < len(d.Journal.Records); i++ {
		v := d.Journal.Records[i].Changes[0].After.Participant
		v.Role, v.CatalogVersion, v.Operations = "participant", 1, []string{"report"}
		if supervisor && i == len(d.Journal.Records)-1 {
			v.Role = "supervisor"
		}
	}
	return d
}
func newReservationFixture(t *testing.T, generic, supervisor bool) *reservationFixture {
	t.Helper()
	f := &reservationFixture{p: new(CheckpointPreparation), backend: newForkTestBackend()}
	op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	f.bridge = mustBridge(t, op)
	pr := preparationRequest(t, preparationSource(t, reservationDocument(t, 3, supervisor)))
	var err error
	f.h, f.req.Preparation, err = f.p.Prepare(context.Background(), pr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { collabClose(t, f.h) })
	f.req.ID = "exact-candidates"
	approve := func(context.Context, CheckpointReservationView) error { return nil }
	f.req.ValidateRecovery, f.req.ValidateGrants, f.req.ValidateProfile = approve, approve, approve
	d, _ := checkpointDecodeDocumentData(f.req.Preparation.Source().candidate.envelope.Payload, checkpointReadLimits{})
	for _, row := range d.Records {
		if row.Participant == nil {
			continue
		}
		v := row.Participant
		tools := []Tool{f.bridge.Tool()}
		if !generic {
			tools, err = f.h.Tools(v.Participant, op)
			if err != nil {
				t.Fatal(err)
			}
		}
		config := AgentConfig{Provider: Codex, Tools: tools}
		if v.Role == "supervisor" {
			config.OutputSchema = CoordinatorOutputSchema()
		}
		team, err := New(Options{Backend: f.backend, Concurrency: 1, Prices: testPrices(), Agents: map[string]AgentConfig{"same": config}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := team.Close(); err != nil {
				t.Error(err)
			}
		})
		a, err := team.Start(context.Background(), "same")
		if err != nil {
			t.Fatal(err)
		}
		if generic {
			if err := f.bridge.Bind(f.h, v.Participant, a); err != nil {
				t.Fatal(err)
			}
		}
		f.req.Bindings = append(f.req.Bindings, CheckpointBinding{v.Participant, v.AgentID, a})
	}
	return f
}
func reservationGates(f *reservationFixture) []bool {
	var out []bool
	for _, b := range f.req.Bindings {
		b.Agent.c.mu.Lock()
		out = append(out, b.Agent.c.forkReserved)
		b.Agent.c.mu.Unlock()
	}
	return out
}
func TestCheckpointReservationCompletePublicCandidatesAndNoAuthority(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			f := newReservationFixture(t, generic, true)
			a := f.req.Bindings[0].Agent
			task, err := a.Message(context.Background(), "healthy reused idle conversation")
			if err != nil {
				t.Fatal(err)
			}
			collabDone(t, task.done)
			if _, err = task.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var calls atomic.Int32
			f.req.ValidateRecovery = func(ctx context.Context, v CheckpointReservationView) error {
				calls.Add(1)
				f.h.Snapshot()
				a.Status()
				if len(v.Candidates) != 3 || v.Candidates[2].Role != "supervisor" {
					return errors.New("incomplete view")
				}
				for _, b := range v.Candidates {
					if b.Agent.Status().Running != 0 {
						return errors.New("model slot")
					}
				}
				v.Candidates[0].Catalog[0].InputSchema["type"] = "mutated"
				close(entered)
				<-release
				return ctx.Err()
			}
			f.req.ValidateGrants = func(_ context.Context, v CheckpointReservationView) error {
				calls.Add(1)
				if v.Candidates[0].Catalog[0].InputSchema["type"] != "object" {
					return errors.New("aliased view")
				}
				return nil
			}
			f.req.ValidateProfile = func(context.Context, CheckpointReservationView) error { calls.Add(1); return nil }
			r, err := f.p.ReserveCandidates(context.Background(), f.req)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { r.Close() })
			collabDone(t, entered)
			if got := reservationGates(f); !reflect.DeepEqual(got, []bool{true, true, true}) {
				t.Fatal(got)
			}
			if _, err := a.Message(context.Background(), "competing"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			if err := f.bridge.Bind(f.h, f.req.Bindings[0].Participant, a); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			if _, _, err := a.c.team.Fork(context.Background(), a, allowFork(a)); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			if err := f.h.Attach(f.req.Bindings[0].Participant, a); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
			if err := f.h.AttachSupervisor("other", a, SupervisorOptions{}); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
			// Unrelated work uses the sole native slot while validation is blocked.
			probe, err := a.c.team.Start(context.Background(), "same")
			if err != nil {
				t.Fatal(err)
			}
			pt, err := probe.Message(context.Background(), "unrelated")
			if err != nil {
				t.Fatal(err)
			}
			collabDone(t, pt.done)
			if _, err := pt.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			unblock()
			collabDone(t, r.Done())
			if err := r.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 3 {
				t.Fatal(calls.Load())
			}
			assertPreparedCore(t, f.h)
			for _, b := range f.req.Bindings {
				b.Agent.c.mu.Lock()
				leased := b.Agent.c.lease != nil || b.Agent.c.membership != nil
				b.Agent.c.mu.Unlock()
				if leased {
					t.Fatal("partial lease")
				}
			}
			if r.ID() != f.req.ID {
				t.Fatal(r.ID())
			}
			r.Close()
			if !reflect.DeepEqual(reservationGates(f), []bool{false, false, false}) {
				t.Fatal("release")
			}
			if _, err := a.Message(context.Background(), "reused after release"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.p.ReserveCandidates(context.Background(), f.req); !errors.Is(err, ErrCheckpointBusy) {
				t.Fatal("attempt reused", err)
			}
		})
	}
}
func TestCheckpointReservationRejectsCompleteSetAtomically(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"missing", "extra", "duplicate", "duplicate-id", "wrong-old", "wrong-handle", "wrong-catalog", "wrong-alias", "closed", "lost", "busy", "busy-turn", "leased", "nil", "receipt", "callbacks", "bound", "timeout", "catalog-version", "supervisor-schema", "original-binding"} {
		t.Run(mode, func(t *testing.T) {
			f := newReservationFixture(t, true, mode == "supervisor-schema")
			var calls atomic.Int32
			f.req.ValidateRecovery = func(context.Context, CheckpointReservationView) error { calls.Add(1); return nil }
			b := f.req.Bindings[2]
			c := b.Agent.c
			before := reservationGates(f)
			switch mode {
			case "missing":
				f.req.Bindings = f.req.Bindings[:2]
			case "extra":
				f.req.Bindings = append(f.req.Bindings, CheckpointBinding{"extra", "old", b.Agent})
			case "duplicate":
				f.req.Bindings[2] = f.req.Bindings[0]
			case "duplicate-id":
				old := c.id
				c.id = f.req.Bindings[0].Agent.c.id
				defer func() { c.id = old }()
			case "wrong-old":
				f.req.Bindings[2].SourceAgentID = "wrong"
			case "wrong-handle":
				c.collaborationTools.handle = nil
			case "wrong-catalog":
				c.collaborationTools.catalog = mustBridge(t, CollaborationWorkOperation()).catalog
			case "wrong-alias":
				c.collaborationTools.participant = "wrong"
			case "closed":
				if err := b.Agent.Close(); err != nil {
					t.Fatal(err)
				}
			case "lost":
				c.interruptLost = true
			case "busy":
				c.forkReserved = true
				before[2] = true
			case "busy-turn":
				release := make(chan struct{})
				t.Cleanup(func() { close(release) })
				f.backend.run = func(ctx context.Context, _ Request) (Response, error) {
					select {
					case <-release:
						return Response{}, nil
					case <-ctx.Done():
						return Response{}, ctx.Err()
					}
				}
				if _, err := b.Agent.Message(context.Background(), "busy turn"); err != nil {
					t.Fatal(err)
				}
			case "leased":
				other, err := NewCollaboration(context.Background(), CollaborationOptions{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { collabClose(t, other) })
				if err := f.bridge.Bind(other, b.Participant, b.Agent); err != nil {
					t.Fatal(err)
				}
				if err := other.Attach(b.Participant, b.Agent); err != nil {
					t.Fatal(err)
				}
			case "nil":
				f.req.Bindings[2].Agent = nil
			case "receipt":
				f.req.Preparation = CheckpointPreparationReceipt{}
			case "callbacks":
				f.req.ValidateProfile = nil
			case "bound":
				f.req.MaxBindings = 2
			case "timeout":
				f.req.Timeout = -1
			case "supervisor-schema":
				delete(c.team.outputs, c.name)
			case "original-binding":
				f.p.bindings = []CheckpointBinding{{Participant: b.Participant, SourceAgentID: b.SourceAgentID, Agent: f.req.Bindings[0].Agent}}
			case "catalog-version": // Historical source version cannot be invented.
				d := reservationDocument(t, 3, false)
				d.Journal.Records[4].Changes[0].After.Participant.CatalogVersion = 2
				f.p.receipt.source = preparationSource(t, d)
				f.req.Preparation = f.p.receipt
			}
			if r, err := f.p.ReserveCandidates(context.Background(), f.req); r != nil || err == nil {
				t.Fatal("accepted", r, err)
			}
			if calls.Load() != 0 {
				t.Fatal("validator ran before full reservation")
			}
			// Restore request descriptors solely to inspect every real controller.
			f.req.Bindings = []CheckpointBinding{{Agent: f.req.Bindings[0].Agent}, {Agent: f.req.Bindings[1].Agent}, {Agent: b.Agent}}
			if got := reservationGates(f); !reflect.DeepEqual(got, before) {
				t.Fatal("partial gates", got, before)
			}
		})
	}
}
func TestCheckpointReservationActualReturnAndStaleReadset(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"reject", "cancel", "timeout", "core-close", "candidate-close", "policy", "resource", "grant", "bind"} {
		t.Run(mode, func(t *testing.T) {
			f := newReservationFixture(t, true, false)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			f.req.ValidateRecovery = func(context.Context, CheckpointReservationView) error {
				f.h.Snapshot()
				close(entered)
				<-release
				if mode == "reject" {
					return errors.New("private host diagnostics")
				}
				return nil
			}
			if mode == "timeout" {
				f.req.Timeout = 250 * time.Millisecond
			}
			r, err := f.p.ReserveCandidates(context.Background(), f.req)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { r.Close() })
			collabDone(t, entered)
			var coreClosed chan struct{}
			switch mode {
			case "cancel":
				r.Close()
			case "timeout":
				collabDone(t, r.context.Done())
			case "core-close":
				coreClosed = make(chan struct{})
				go func() { _ = f.h.Close(); close(coreClosed) }()
				collabDone(t, r.context.Done())
				select {
				case <-coreClosed:
					t.Fatal("core abandoned validator")
				default:
				}
			case "candidate-close":
				if err := f.req.Bindings[0].Agent.Close(); err != nil {
					t.Fatal(err)
				}
			case "policy":
				f.h.mu.Lock()
				f.h.callbackRevision++
				f.h.mu.Unlock()
			case "resource":
				f.h.mu.Lock()
				if err := f.h.initWorkOwnership(&WorkOwnershipOptions{}); err != nil {
					t.Error(err)
				}
				f.h.mu.Unlock()
			case "grant":
				c := f.req.Bindings[0].Agent.c
				c.mu.Lock()
				c.collaborationTools.grantRevision++
				c.mu.Unlock()
			case "bind":
				c := f.req.Bindings[0].Agent.c
				c.mu.Lock()
				c.collaborationTools.participant = "changed"
				c.mu.Unlock()
			}
			select {
			case <-r.Done():
				t.Fatal("abandoned callback")
			default:
			}
			if !reflect.DeepEqual(reservationGates(f), []bool{true, true, true}) {
				t.Fatal("released physical callback owner")
			}
			wait, cancel := context.WithTimeout(context.Background(), time.Millisecond)
			defer cancel()
			if err := r.Wait(wait); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			unblock()
			collabDone(t, r.Done())
			if err := r.Wait(context.Background()); err == nil {
				t.Fatal("stale/cancelled validation accepted")
			}
			if coreClosed != nil {
				collabDone(t, coreClosed)
			}
			if !reflect.DeepEqual(reservationGates(f), []bool{false, false, false}) {
				t.Fatal("gate retained after actual return")
			}
			if mode != "candidate-close" {
				if _, err := f.req.Bindings[0].Agent.Message(context.Background(), "reuse after rejection"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
func TestCheckpointReservationSourceRolesAndHistoricalReadCompatibility(t *testing.T) {
	t.Parallel()
	old := preparationSource(t, documentFixture(t, 3))
	var p CheckpointPreparation
	h, receipt, err := p.Prepare(context.Background(), preparationRequest(t, old))
	if err != nil {
		t.Fatal(err)
	}
	defer collabClose(t, h)
	approve := func(context.Context, CheckpointReservationView) error { return nil }
	if _, err := p.ReserveCandidates(context.Background(), CheckpointReservationRequest{ID: "roles", Preparation: receipt, ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve}); !errors.Is(err, ErrCheckpointUnsupported) {
		t.Fatal("missing role invented", err)
	}
	for _, mode := range []string{"missing", "unknown", "unannounced", "two-supervisors"} {
		t.Run(mode, func(t *testing.T) {
			d := reservationDocument(t, 2, true)
			switch mode {
			case "missing":
				d.Journal.Records[2].Changes[0].After.Participant.Role = ""
			case "unknown":
				d.Journal.Records[2].Changes[0].After.Participant.Role = "coordinator"
			case "unannounced":
				d.Features = checkpointDocumentFeatures()
			case "two-supervisors":
				d.Journal.Records[2].Changes[0].After.Participant.Role = "supervisor"
			}
			documentRecount(t, &d)
			codec := documentCodec(t, checkpointReadLimits{})
			if _, err := codec.encode(documentHeader(d), documentJSON(t, d)); err == nil {
				t.Fatal("invalid role source accepted")
			}
		})
	}
	// Simulate a reader predating participant_roles_v1: the new header must fail
	// feature negotiation while the current reader still accepts old bytes.
	d := reservationDocument(t, 1, true)
	source := preparationSource(t, d)
	legacy := *documentCodec(t, checkpointReadLimits{})
	legacy.schema.features = checkpointDocumentFeatures()
	if err := legacy.validateHeader(source.candidate.envelope.Header); !errors.Is(err, ErrCheckpointUnsupported) {
		t.Fatal(err)
	}
	if _, err := ReadCheckpoint(bytes.NewReader(old.Bytes()), CheckpointReadLimits{MaxFeatures: 2}); err != nil {
		t.Fatal("old inert read", err)
	}
	if _, err := ReadCheckpoint(bytes.NewReader(source.Bytes()), CheckpointReadLimits{MaxFeatures: 2}); err == nil {
		t.Fatal("artifact exceeded feature ceiling")
	}
}
func TestCheckpointRoleHistoryRequiresOriginalLeaseEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                   string
		retire, current, valid bool
		lease                  uint64
	}{
		{"live-rewrite", false, true, false, 1},
		{"changed-counter-rewrite", false, true, false, 2},
		{"retirement-rewrite", false, false, false, 1},
		{"retired-rewrite", true, false, false, 1},
		{"independent-counter-collision", true, true, true, 1},
		{"new-counter", true, true, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := reservationDocument(t, 1, false)
			d.Journal.Records[2].Changes[0].After.Participant.LeaseRevision = 1
			appendRow := func(role string, current bool, lease uint64) {
				r := d.Journal.Records[len(d.Journal.Records)-1]
				before := *r.Changes[0].After
				after, v := before, *before.Participant
				v.Role, v.Current, v.Retired, v.LeaseRevision = role, current, !current, lease
				after.Participant, after.Version = &v, before.Version+1
				d.Journal.Records[len(d.Journal.Records)-1].Terminal = false
				r.ID, r.TransactionID = fmt.Sprint("role-", after.Version), fmt.Sprint("role-tx-", after.Version)
				r.Sequence++
				r.Before = r.After
				r.After.Revision++
				r.After.JournalSequence++
				r.Changes = []checkpointJournalChange{{Before: &before, After: &after}}
				d.Journal.Records = append(d.Journal.Records, r)
			}
			if tc.retire {
				appendRow("participant", false, 1)
			}
			appendRow("supervisor", tc.current, tc.lease)
			documentRecount(t, &d)
			_, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
			if (err == nil) != tc.valid {
				t.Fatal("original lease role boundary", err)
			}
		})
	}
}
