package agents

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newRuntimeJournalTest(t *testing.T, o CollaborationOptions, j *CheckpointJournalOptions) *Collaboration {
	t.Helper()
	h, err := NewCheckpointCollaboration(context.Background(), CheckpointCollaborationOptions{CollaborationOptions: o, Journal: j})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collabClose(t, h) })
	return h
}

func runtimeJournalState(t *testing.T, h *Collaboration) (checkpointJournalSnapshot, []checkpointStateRecord, checkpointOwnerConfiguration) {
	t.Helper()
	if h.journal == nil {
		t.Fatal("journal not initialized")
	}
	s, rows, err := h.journal.read()
	if err != nil {
		t.Fatal(err)
	}
	var c checkpointOwnerConfiguration
	for _, row := range rows {
		if row.Policy != nil && row.Policy.Configuration != nil {
			c = *row.Policy.Configuration
		}
	}
	if c.Version != 1 {
		t.Fatal("missing owner configuration")
	}
	return s, rows, c
}
func runtimeCapacity(c checkpointOwnerConfiguration, kind string) uint64 {
	for _, v := range c.Capacities {
		if v.Kind == kind {
			return v.Value
		}
	}
	return 0
}
func runtimeTimeout(c checkpointOwnerConfiguration, kind string) time.Duration {
	for _, v := range c.Timeouts {
		if v.Kind == kind {
			return time.Duration(v.Nanoseconds)
		}
	}
	return 0
}

func TestCheckpointRuntimeDefaultOffAndNoExtraNativeWork(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "on"}[enabled], func(t *testing.T) {
			var runs atomic.Int32
			_, a := collaborationFixture(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				runs.Add(1)
				return Response{Text: r.Prompt}, nil
			}))
			input := make(chan Work, 1)
			o := collaborationOptions{CollaborationOptions: CollaborationOptions{Work: input}}
			if enabled {
				o.Journal = &CheckpointJournalOptions{}
			}
			h, err := newPreparedCollaboration(context.Background(), o)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = collabClose(t, h) })
			if (h.journal != nil) != enabled {
				t.Fatal("default opt-in changed")
			}
			if runs.Load() != 0 {
				t.Fatal("construction ran model")
			}
			if enabled {
				s, rows, _ := runtimeJournalState(t, h)
				if len(s.Records) != 1 || len(rows) != 3 || s.Position != (checkpointPosition{Revision: 1, JournalSequence: 1}) || s.Reserved.Entries != 3 {
					t.Fatal("genesis not established before intake", s)
				}
			}
			h.mu.Lock()
			err = h.startLocked()
			h.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			attachTest(t, h, "alice", a)
			input <- Work{ID: "work", Assignee: "alice", Goal: "private prompt"}
			close(input)
			if !collabReceive(t, h.Admissions()).Admitted {
				t.Fatal("work rejected")
			}
			if got := collabReceive(t, h.Outcomes()); got.State != "completed" || got.Outcome.Result.Text != "private prompt" {
				t.Fatal(got)
			}
			collabDone(t, h.Done())
			if runs.Load() != 1 {
				t.Fatal("extra model work", runs.Load())
			}
			if enabled {
				s, _, _ := runtimeJournalState(t, h)
				if bytes.Contains(documentJSON(t, s), []byte("private prompt")) {
					t.Fatal("unintegrated journal captured content")
				}
			}
			if c, err := h.CaptureCheckpoint(context.Background()); c != nil || !errors.Is(err, ErrCheckpointUnsupported) {
				t.Fatal("partial capture certified", c, err)
			}
			// Borrowed agents remain independently usable after collaboration completion.
			if _, err := a.Message(context.Background(), "next"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCheckpointRuntimeGenesisOriginalNormalizedOwners(t *testing.T) {
	var callbacks atomic.Int32
	journal := &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "host-status", Version: "v2"}}}
	o := CollaborationOptions{
		MaxPending: 7, MaxWork: 19, MaxParticipants: 5, AdmissionCapacity: 3, OutcomeCapacity: 4, EventCapacity: 9, WorkTimeout: 2 * time.Minute,
		AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
			callbacks.Add(1)
			return WorkStatusDecision{}, nil
		}, MaxReports: 17},
		Peers: &PeerOptions{MaxProposals: 21}, Coordinator: &CoordinatorOptions{ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { callbacks.Add(1); return nil }},
		Participants: &ParticipantOptions{}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { callbacks.Add(1); return nil }},
		WorkLiveness: &WorkLivenessOptions{Handler: func(context.Context, WorkEscalation) error { callbacks.Add(1); return nil }}, Limits: &CollaborationLimits{MaxNativeAttempts: 11}, Delivery: &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}}
	h := newRuntimeJournalTest(t, o, journal)
	s, rows, c := runtimeJournalState(t, h)
	if callbacks.Load() != 0 {
		t.Fatal("genesis invoked host policy")
	}
	if c.OwnershipRevision != 1 || c.ParticipantPolicyRevision != 1 {
		t.Fatal("original revisions", c)
	}
	for kind, want := range map[string]uint64{"work.pending": 7, "work.history": 19, "participants": 5, "output.admissions": 3, "output.outcomes": 4, "output.events": 9, "delivery.active": 1, "delivery.intents": 4096, "assigned.assignments": 32, "assigned.reports": 17, "peer.proposals": 21, "coordinator.repairs": 3, "participant.grants": 128, "ownership.nodes": 2048, "liveness.pings": 3, "limits.native_attempts": 11} {
		if got := runtimeCapacity(c, kind); got != want {
			t.Errorf("%s=%d want %d", kind, got, want)
		}
	}
	if runtimeTimeout(c, "work") != 2*time.Minute || runtimeTimeout(c, "assigned.policy") != 30*time.Second || runtimeTimeout(c, "limits.work") != 2*time.Minute {
		t.Fatal("effective timeouts", c.Timeouts)
	}
	expected := []checkpointSemanticRequirement{{Kind: "grant_validator", Identity: "unknown", NeedsRebind: true}, {Kind: "liveness_handler", Identity: "unknown", NeedsRebind: true}, {Kind: "ownership_validator", Identity: "unknown", NeedsRebind: true}, {Kind: "status_policy", Identity: "known", HostID: "host-status", Version: "v2", NeedsRebind: true}}
	if !reflect.DeepEqual(c.Requirements, expected) {
		t.Fatal("installed requirements", c.Requirements)
	}
	// Original caller settings and identities cannot mutate the accepted genesis.
	journal.PolicyRequirements[0].HostID = "changed"
	o.AssignedWork.MaxReports = 999
	o.Coordinator.MaxRepairs = 999
	_, _, again := runtimeJournalState(t, h)
	if !reflect.DeepEqual(c, again) {
		t.Fatal("caller changed original configuration")
	}
	g := rows[1].Genesis
	if g.OriginID != s.OriginID || g.CollaborationID != h.ID() || g.MaxPending != 7 || g.MaxWork != 19 || !g.DeliveryConfigured || g.DeliveryMode != "fifo" || g.MaxActive != 1 {
		t.Fatal("genesis projection", g)
	}
	// The actual production whole-history validator accepts the atomic genesis.
	// This internal fixture is never returned through CaptureCheckpoint.
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint", StoreID: "store", Generation: 1, JournalFirst: 1}, OriginID: s.OriginID, CollaborationID: h.ID(), Features: checkpointDocumentFeatures(), Position: s.Position, Content: s.Options.Content, Lifecycle: *rows[2].Lifecycle, Records: rows, Journal: s}
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err != nil {
		t.Fatal("genesis history invalid", err)
	}
	if s.ValidationReserved == 0 || len(s.Reservations) != 3 || !s.Reservations[0].Accepted || !s.Records[0].Terminal || s.Reservations[2].Kind != "limit_observation" || !s.Reservations[2].Accepted || s.Reservations[2].Terminal.Entries != 1 {
		t.Fatal("genesis reservation not settled", s)
	}
}

func TestCheckpointRuntimeBoundsPoliciesAndDisabledLiveness(t *testing.T) {
	for _, o := range []CheckpointJournalOptions{
		{MaxEntries: 1}, {MaxBytes: 1024}, {MaxHistory: 1}, {MaxValidationBytes: 1},
		{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "absent", Version: "1"}}},
		{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"secret"}}}},
	} {
		h, err := NewCheckpointCollaboration(context.Background(), CheckpointCollaborationOptions{Journal: &o})
		if h != nil || err == nil {
			if h != nil {
				_ = collabClose(t, h)
			}
			t.Fatal("invalid journal admitted", o, err)
		}
	}
	h := newRuntimeJournalTest(t, CollaborationOptions{WorkLiveness: &WorkLivenessOptions{Disabled: true, Handler: func(context.Context, WorkEscalation) error { t.Error("disabled handler"); return nil }}}, &CheckpointJournalOptions{})
	_, rows, c := runtimeJournalState(t, h)
	if len(c.Requirements) != 0 || runtimeCapacity(c, "liveness.pings") != 0 || rows[1].Genesis.DeliveryConfigured {
		t.Fatal("disabled liveness projected as installed")
	}
}

func TestCheckpointRuntimeCopiesContentConfigurationAndConcurrentGuard(t *testing.T) {
	o := &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"allowed"}}, Metadata: CheckpointContentBounds{MaxBytes: 1024}}}
	h := newRuntimeJournalTest(t, CollaborationOptions{}, o)
	o.Content.Policy.Categories[0] = "reports"
	o.Content.Policy.MetadataKeys[0] = "private"
	s, _, _ := runtimeJournalState(t, h)
	if !reflect.DeepEqual(s.Options.Content.Policy, checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"allowed"}}) || s.Options.Content.Metadata.MaxBytes != 1024 {
		t.Fatal("content configuration alias")
	}
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 20; k++ {
				c, err := h.CaptureCheckpoint(context.Background())
				if c != nil || !errors.Is(err, ErrCheckpointUnsupported) {
					t.Error("capture guard", c, err)
				}
				_, _, err = h.journal.read()
				if err != nil {
					t.Error(err)
				}
			}
		}()
	}
	workersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersDone)
	}()
	_ = collabClose(t, h)
	collabDone(t, workersDone)
	after, _, _ := runtimeJournalState(t, h)
	if !reflect.DeepEqual(s.Options, after.Options) || len(after.Records) != len(s.Records)+2 || !after.Records[len(after.Records)-1].Changes[0].After.Lifecycle.Done {
		t.Fatal("guard changed configuration or shutdown missed lifecycle")
	}
}

func TestCheckpointRuntimeIndependentStoresAndMissingCapture(t *testing.T) {
	h := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	other := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	a, _, _ := runtimeJournalState(t, h)
	b, _, _ := runtimeJournalState(t, other)
	if a.OriginID == b.OriginID || h.ID() == other.ID() {
		t.Fatal("shared journal identity")
	}
	openStore := func() *CheckpointStore {
		t.Helper()
		if runtime.GOOS != "linux" {
			codec := documentCodec(t, checkpointReadLimits{})
			internal, err := newCheckpointStore(&checkpointStoreFake{id: checkpointFileIdentity{1, 1}}, codec, checkpointStoreLimits{})
			if err != nil {
				t.Fatal(err)
			}
			return &CheckpointStore{store: internal}
		}
		dir := t.TempDir()
		if err := os.Chmod(dir, 0700); err != nil {
			t.Fatal(err)
		}
		s, err := OpenCheckpointStore(filepath.Join(dir, "state.checkpoint"), CheckpointStoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := openStore()
	defer first.Close()
	second := openStore()
	defer second.Close()
	_ = collabClose(t, h)
	for _, s := range []*CheckpointStore{first, second} {
		snapshot, err := s.Snapshot(context.Background())
		if err != nil || snapshot.Confirmed != nil || snapshot.Pending != nil {
			t.Fatal("runtime touched independent store", snapshot, err)
		}
	}
	disabled := newCollaborationTest(t, CollaborationOptions{})
	_, err := disabled.CaptureCheckpoint(context.Background())
	var detail *CheckpointError
	if !errors.As(err, &detail) || detail.Operation() != "capture_journal_disabled" {
		t.Fatal("missing journal", err)
	}
	_, err = h.CaptureCheckpoint(context.Background())
	if !errors.As(err, &detail) || detail.Operation() != "capture_owner_coverage" {
		t.Fatal("closed partial capture", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got, err := h.CaptureCheckpoint(ctx); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled capture", got, err)
	}
	if got, err := h.CaptureCheckpoint(nil); got != nil || !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal("nil context", got, err)
	}
	var absent *Collaboration
	if got, err := absent.CaptureCheckpoint(context.Background()); got != nil || !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal("nil collaboration", got, err)
	}
}
