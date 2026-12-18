package agents

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func preparationSource(t *testing.T, d checkpointStateDocument) *Checkpoint {
	t.Helper()
	documentRecount(t, &d)
	c, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	source, err := ReadCheckpoint(bytes.NewReader(c.bytes), CheckpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	return source
}

func preparationRequest(t *testing.T, source *Checkpoint) CheckpointPreparationRequest {
	t.Helper()
	s, err := newCheckpointStore(&checkpointStoreFake{id: checkpointFileIdentity{1, 1}}, documentCodec(t, checkpointReadLimits{}), checkpointStoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	store := &CheckpointStore{store: s}
	receipt, err := store.Commit(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return CheckpointPreparationRequest{ID: "prepared-a", Source: source, Receipt: receipt}
}

func TestCheckpointPreparationConfirmedIdentityAndPausedLifetime(t *testing.T) {
	t.Parallel()
	req := preparationRequest(t, preparationSource(t, documentFixture(t, 2)))
	var p CheckpointPreparation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, r, err := p.Prepare(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	assertPreparedCore(t, h)
	if r.ID() != req.ID || !r.Confirmed() || len(r.RequestDigest()) != 64 || r.Source().ArtifactDigest() != req.Source.ArtifactDigest() || !reflect.DeepEqual(r.Source().Header(), req.Source.Header()) {
		t.Fatal("source/preparation identity lost", r)
	}
	r.Source().Bytes()[0] = '!'
	if r.Source().Bytes()[0] != '{' {
		t.Fatal("receipt source mutated")
	}
	retries := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			got, retry, err := p.Prepare(ctx, req)
			if err == nil && (got != h || retry.RequestDigest() != r.RequestDigest()) {
				err = errors.New("retry changed preparation identity")
			}
			retries <- err
		}()
	}
	for i := 0; i < 8; i++ {
		if err := collabReceive(t, retries); err != nil {
			t.Fatal("idempotence", err)
		}
	}
	changed := req
	changed.ID = "prepared-b"
	if got, _, err := p.Prepare(ctx, changed); got != nil || !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("identity replaced", err)
	}
	changed = req
	changed.AllowUnconfirmed = true
	if _, _, err := p.Prepare(ctx, changed); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("mode replaced", err)
	}
	cancel()
	collabDone(t, h.Done())
	preparedOutputClosed(t, h.Admissions())
	preparedOutputClosed(t, h.Outcomes())
	preparedOutputClosed(t, h.Events())
	if got, _, err := p.Prepare(context.Background(), req); got != nil || !errors.Is(err, ErrCheckpointClosed) {
		t.Fatal("closed owner reused", err)
	}
}

func TestCheckpointPreparationDurabilityIsExactAndFrozen(t *testing.T) {
	t.Parallel()
	source := preparationSource(t, documentFixture(t, 2))
	files := &checkpointStoreFake{id: checkpointFileIdentity{1, 1}}
	s, err := newCheckpointStore(files, documentCodec(t, checkpointReadLimits{}), checkpointStoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	store := &CheckpointStore{store: s}
	defer store.Close()
	files.hook = func(op string) error {
		if op == "directory-sync" {
			return errors.New("private-storage-error")
		}
		return nil
	}
	unconfirmed, err := store.Commit(context.Background(), source)
	if !errors.Is(err, ErrCheckpointUnconfirmed) || unconfirmed.Confirmed() {
		t.Fatal(err)
	}
	req := CheckpointPreparationRequest{ID: "prepared-a", Source: source, Receipt: unconfirmed}
	var p CheckpointPreparation
	if _, _, err := p.Prepare(context.Background(), req); !errors.Is(err, ErrCheckpointUnconfirmed) {
		t.Fatal("unconfirmed default", err)
	}
	req.AllowUnconfirmed = true
	h, r, err := p.Prepare(context.Background(), req)
	if err != nil || r.Confirmed() {
		t.Fatal("explicit unconfirmed", r, err)
	}
	defer collabClose(t, h)
	files.hook = nil
	confirmed, err := store.Confirm(context.Background(), source.ArtifactDigest())
	if err != nil || !confirmed.Confirmed() || r.Confirmed() {
		t.Fatal("confirmation promoted preparation", err)
	}
	req.Receipt = confirmed
	if _, _, err := p.Prepare(context.Background(), req); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("preparation promoted", err)
	}
	var next CheckpointPreparation
	req.Source = publicCheckpointFixture(t, source)
	if _, _, err := next.Prepare(context.Background(), req); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal("mismatched generation/receipt", err)
	}
	req.Source, req.Receipt = source, CheckpointDurabilityReceipt{}
	h2, r2, err := next.Prepare(context.Background(), req)
	if err != nil || r2.Confirmed() {
		t.Fatal("explicit visible source", err)
	}
	defer collabClose(t, h2)
}

func TestCheckpointPreparationBoundsAndZeroRequests(t *testing.T) {
	t.Parallel()
	good := preparationRequest(t, preparationSource(t, documentFixture(t, 2)))
	for _, tc := range []struct {
		name   string
		change func(*CheckpointPreparationRequest)
		kind   error
	}{
		{"missing-id", func(r *CheckpointPreparationRequest) { r.ID = "" }, ErrCheckpointInvalid},
		{"nil-source", func(r *CheckpointPreparationRequest) { r.Source = nil }, ErrCheckpointInvalid},
		{"zero-source", func(r *CheckpointPreparationRequest) { r.Source = new(Checkpoint) }, ErrCheckpointInvalid},
		{"negative-bindings", func(r *CheckpointPreparationRequest) { r.Limits.MaxBindings = -1 }, ErrCheckpointInvalid},
		{"excess-bindings-limit", func(r *CheckpointPreparationRequest) { r.Limits.MaxBindings = 1025 }, ErrCheckpointInvalid},
		{"metadata-limit", func(r *CheckpointPreparationRequest) { r.Limits.MaxRequestBytes = 1 }, ErrCheckpointLimit},
		{"excess-metadata-limit", func(r *CheckpointPreparationRequest) { r.Limits.MaxRequestBytes = (16 << 20) + 1 }, ErrCheckpointInvalid},
		{"source-bytes", func(r *CheckpointPreparationRequest) {
			r.Limits.ReadLimits.MaxBytes = 1
			r.Limits.ReadLimits.MaxStringBytes = 1
		}, ErrCheckpointLimit},
		{"source-records", func(r *CheckpointPreparationRequest) { r.Limits.ReadLimits.MaxRecords = 1 }, ErrCheckpointInvalid},
		{"source-validation", func(r *CheckpointPreparationRequest) { r.Limits.ReadLimits.MaxValidationBytes = 1 }, ErrCheckpointLimit},
		{"bindings", func(r *CheckpointPreparationRequest) { r.Bindings = make([]CheckpointBinding, 33) }, ErrCheckpointLimit},
		{"policies", func(r *CheckpointPreparationRequest) { r.Policies = make([]CheckpointPolicyRequirement, 17) }, ErrCheckpointLimit},
		{"unknown-policy", func(r *CheckpointPreparationRequest) {
			r.Policies = []CheckpointPolicyRequirement{{"private", "id", "1"}}
		}, ErrCheckpointInvalid},
		{"duplicate-policy", func(r *CheckpointPreparationRequest) {
			r.Policies = []CheckpointPolicyRequirement{{"status_policy", "id", "1"}, {"status_policy", "id", "1"}}
		}, ErrCheckpointInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := good
			tc.change(&r)
			var p CheckpointPreparation
			h, receipt, err := p.Prepare(context.Background(), r)
			if h != nil || receipt.ID() != "" || !errors.Is(err, tc.kind) || p.core != nil {
				t.Fatal("invalid request allocated", err)
			}
		})
	}
	var p *CheckpointPreparation
	if _, _, err := p.Prepare(context.Background(), good); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	p = new(CheckpointPreparation)
	if _, _, err := p.Prepare(nil, good); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := p.Prepare(ctx, good); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCheckpointPreparationRequiresKnownSourcePolicy(t *testing.T) {
	t.Parallel()
	for _, identity := range []string{"known", "unknown"} {
		for _, supplied := range []string{"missing", "wrong", "matching"} {
			t.Run(identity+"/"+supplied, func(t *testing.T) {
				d := documentFixture(t, 3)
				requirement := checkpointSemanticRequirement{Kind: "status_policy", Identity: identity, NeedsRebind: true}
				if identity == "known" {
					requirement.HostID, requirement.Version = "host.status", "2"
				}
				d.Journal.Records[2].Changes[0].After = &checkpointStateRecord{Kind: "policy", ID: "policy-a", Version: 1, Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &checkpointOwnerConfiguration{Version: 1, Requirements: []checkpointSemanticRequirement{requirement}}}}
				req := preparationRequest(t, preparationSource(t, d))
				if supplied != "missing" {
					req.Policies = []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "host.status", Version: "2"}}
				}
				if supplied == "wrong" {
					req.Policies[0].Version = "1"
				}
				var p CheckpointPreparation
				h, _, err := p.Prepare(context.Background(), req)
				if identity == "known" && supplied == "matching" {
					if err != nil {
						t.Fatal(err)
					}
					defer collabClose(t, h)
					assertPreparedCore(t, h)
				} else if h != nil || !errors.Is(err, ErrCheckpointUnsupported) {
					t.Fatal("unknown/missing semantics accepted", err)
				}
			})
		}
	}
}

func TestCheckpointPreparationCallerIdentityCannotFillUnknownSourceSemantics(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"required", "active"} {
		for _, storedVersion := range []string{"", "2"} {
			t.Run(state+"/"+storedVersion, func(t *testing.T) {
				d := documentFixture(t, 2)
				policy := checkpointStateRecord{Kind: "policy", ID: "policy-a", Version: 1, Policy: &checkpointPolicyRecord{Kind: "status_policy", State: state, HostID: "host.status", NeedsRebind: true}}
				d.Journal.Records[0].Changes = append(d.Journal.Records[0].Changes, checkpointJournalChange{After: &policy})
				if state == "active" {
					d.Journal.Records[0].Changes[0].After.Genesis.RequiredPolicies = []checkpointReference{{"policy", "policy-a", 1}}
				}
				if storedVersion != "" {
					config := checkpointStateRecord{Kind: "policy", ID: "configuration-a", Version: 1, Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &checkpointOwnerConfiguration{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "known", HostID: "host.status", Version: storedVersion, NeedsRebind: true}}}}}
					d.Journal.Records[0].Changes = append(d.Journal.Records[0].Changes, checkpointJournalChange{After: &config})
				}
				req := preparationRequest(t, preparationSource(t, d))
				req.Policies = []CheckpointPolicyRequirement{{"status_policy", "host.status", "2"}}
				var p CheckpointPreparation
				h, _, err := p.Prepare(context.Background(), req)
				if storedVersion == "" {
					if h != nil || !errors.Is(err, ErrCheckpointUnsupported) {
						t.Fatal("caller supplied missing historical semantics", err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					defer collabClose(t, h)
					assertPreparedCore(t, h)
				}
			})
		}
	}
}

func TestCheckpointPreparationBindingsRemainDescriptiveAndNativeOff(t *testing.T) {
	t.Parallel()
	source := preparationSource(t, documentFixture(t, 4))
	for _, mode := range []string{"absent", "unknown", "unsupported", "advertised", "fork-only"} {
		t.Run(mode, func(t *testing.T) {
			backend := newForkTestBackend()
			var caps, runs atomic.Int32
			backend.onCaps = func() { caps.Add(1) }
			backend.run = func(context.Context, Request) (Response, error) { runs.Add(1); return Response{}, nil }
			backend.capability = Capability{Feature: FeatureResume, Support: SupportSupported, Availability: AvailabilityAvailable}
			if mode == "unknown" {
				backend.capability.Support = SupportUnknown
			}
			if mode == "unsupported" {
				backend.capability.Support = SupportUnsupported
			}
			if mode == "fork-only" {
				backend.capability.Feature = FeatureFork
			}
			var b Backend = backend
			if mode == "absent" {
				b = backendFunc(backend.Run)
			}
			_, a, _ := forkTestTeam(t, b, nil)
			defer runtime.KeepAlive(a)
			req := preparationRequest(t, source)
			req.Bindings = []CheckpointBinding{{Participant: "record-0002", SourceAgentID: "agent-record-0002", Agent: a}}
			var p CheckpointPreparation
			h, receipt, err := p.Prepare(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			defer collabClose(t, h)
			assertPreparedCore(t, h)
			if err := h.Attach(req.Bindings[0].Participant, a); !errors.Is(err, ErrClosed) {
				t.Fatal("paused Attach", err)
			}
			req.Bindings[0].SourceAgentID = "changed"
			if p.bindings[0].SourceAgentID != "agent-record-0002" {
				t.Fatal("request aliases retained bindings")
			}
			req.Bindings[0].SourceAgentID = "agent-record-0002"
			req.NativeResume = true
			if got, _, err := p.Prepare(context.Background(), req); got != nil || !errors.Is(err, ErrUnsupportedFeature) {
				t.Fatal("native enabled", err)
			}
			if receipt.Confirmed() != true || caps.Load() != 0 || runs.Load() != 0 || len(backend.forks) != 0 {
				t.Fatal("preparation invoked backend", caps.Load(), runs.Load())
			}
			for _, change := range []func(*CheckpointPreparationRequest){
				func(r *CheckpointPreparationRequest) { r.Bindings[0].SourceAgentID = "stale" },
				func(r *CheckpointPreparationRequest) { r.Bindings[0].Participant = "missing" },
				func(r *CheckpointPreparationRequest) { r.Bindings[0].Agent = nil },
				func(r *CheckpointPreparationRequest) { r.Bindings = append(r.Bindings, r.Bindings[0]) },
				func(r *CheckpointPreparationRequest) {
					r.Bindings = append(r.Bindings, CheckpointBinding{"record-0003", "agent-record-0003", a})
				},
			} {
				bad := req
				bad.NativeResume = false
				bad.Bindings = append([]CheckpointBinding(nil), req.Bindings...)
				change(&bad)
				if _, _, err := new(CheckpointPreparation).Prepare(context.Background(), bad); !errors.Is(err, ErrCheckpointInvalid) {
					t.Fatal("bad binding", err)
				}
			}
		})
	}
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		snapshot, err := ReviewedCapabilities(provider)
		if err != nil || snapshot.Lookup(FeatureResume).Support != SupportUnsupported {
			t.Fatal("reviewed resume", provider, err)
		}
	}
}

func TestCheckpointPreparationStrictPublicSourceReads(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 3)
	c, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*checkpointEnvelope)
	}{
		{"major", func(e *checkpointEnvelope) { e.Header.Major++ }},
		{"minor", func(e *checkpointEnvelope) { e.Header.Minor++ }},
		{"profile", func(e *checkpointEnvelope) { e.Header.Profile = "private-profile" }},
		{"feature", func(e *checkpointEnvelope) { e.Header.RequiredFeatures = append(e.Header.RequiredFeatures, "unknown") }},
		{"identity", func(e *checkpointEnvelope) { e.Header.StoreID = "other" }},
		{"revision", func(e *checkpointEnvelope) { e.Header.Position.Revision++ }},
		{"digest", func(e *checkpointEnvelope) { e.Header.PayloadDigest = strings.Repeat("0", 64) }},
		{"duplicate-json", func(e *checkpointEnvelope) { e.Payload = append([]byte(`{"schema":1,`), e.Payload[1:]...) }},
		{"foreign-key", func(e *checkpointEnvelope) {
			bad := documentFixture(t, 3)
			row := checkpointFixture("assignment")
			row.ID, row.Version = "assignment-a", 1
			bad.Journal.Records[2].Changes[0].After = &row
			documentRecount(t, &bad)
			e.Payload = documentJSON(t, bad)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := c.envelope
			e.Header = copyCheckpointHeader(e.Header)
			e.Payload = append([]byte(nil), e.Payload...)
			tc.mutate(&e)
			artifact := documentResign(t, e)
			if tc.name == "digest" {
				artifact = bytes.ReplaceAll(artifact, []byte(c.envelope.Header.PayloadDigest), []byte(strings.Repeat("0", 64)))
			}
			source, err := ReadCheckpoint(bytes.NewReader(artifact), CheckpointReadLimits{})
			if source != nil || err == nil {
				t.Fatal("invalid source passed public read")
			}
			var safe *CheckpointError
			if !errors.As(err, &safe) {
				t.Fatal("unsafe public error", err)
			}
		})
	}
}

func TestCheckpointPreparationAcceptedAtomicJournalAndApprovedContent(t *testing.T) {
	t.Parallel()
	for _, included := range []bool{false, true} {
		t.Run(map[bool]string{false: "atomic-rows", true: "approved-content"}[included], func(t *testing.T) {
			o := checkpointJournalOptions{MaxEntries: 2, MaxBytes: 1 << 20, MaxHistory: 8, MaxPhysical: 1, MaxReservations: 1, MaxRecordBytes: 512 << 10, MaxRecordHistory: 2, MaxValidationBytes: 1 << 24}
			if included {
				o.Content.Policy.Categories = []string{"work_messages"}
				o.Content.WorkMessages = checkpointContentBounds{MaxBytes: 128 << 10, MaxDepth: 64, MaxFields: 256}
			}
			j, err := newCheckpointJournal("origin-a", o)
			if err != nil {
				t.Fatal(err)
			}
			row := checkpointFixture("participant")
			if included {
				row = checkpointFixture("work")
				row.Work.Goal, err = checkpointProjectText(j.snapshot.Options.Content, "work_messages", strings.Repeat("approved-content-", 5<<10), nil, true, true)
				if err != nil {
					t.Fatal(err)
				}
			}
			rows := []checkpointStateRecord{checkpointFixture("genesis"), checkpointFixture("lifecycle"), row}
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
			r := journalRecord(j, "atomic-roots", changes...)
			r.Terminal = true
			journalAppend(t, j, id, r)
			snapshot, cut := journalRead(t, j)
			d := documentFixture(t, 2)
			d.Content, d.Journal, d.Records, d.Position = snapshot.Options.Content, snapshot, cut, snapshot.Position
			if included {
				d.Features = checkpointRoleFeatures()
			}
			limits := CheckpointReadLimits{MaxStringBytes: 128 << 10, MaxDepth: 256}
			codec := documentCodec(t, checkpointReadLimits(limits))
			candidate, err := codec.encode(documentHeader(d), documentJSON(t, d))
			if err != nil {
				t.Fatal(err)
			}
			source, err := ReadCheckpoint(bytes.NewReader(candidate.bytes), limits)
			if err != nil {
				t.Fatal(err)
			}
			store, err := newCheckpointStore(&checkpointStoreFake{id: checkpointFileIdentity{1, 1}}, codec, checkpointStoreLimits{})
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			receipt, err := (&CheckpointStore{store: store}).Commit(context.Background(), source)
			if err != nil {
				t.Fatal(err)
			}
			request := CheckpointPreparationRequest{ID: "atomic-source", Source: source, Receipt: receipt}
			var p CheckpointPreparation
			if included {
				if h, _, err := p.Prepare(context.Background(), request); h != nil || err == nil {
					t.Fatal("artifact raised preparation reader ceilings", err)
				}
			}
			request.Limits.ReadLimits = limits
			h, prepared, err := p.Prepare(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			defer collabClose(t, h)
			assertPreparedCore(t, h)
			if !prepared.Confirmed() || prepared.Source().Header().Records != 4 || !bytes.Equal(prepared.Source().Bytes(), candidate.bytes) {
				t.Fatal("preparation changed actual journal source")
			}
			if included {
				approve := func(context.Context, CheckpointReservationView) error { return nil }
				reservation, err := p.ReserveCandidates(context.Background(), CheckpointReservationRequest{ID: "approved-source", Preparation: prepared, ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve})
				if err != nil {
					t.Fatal(err)
				}
				defer reservation.Close()
				collabDone(t, reservation.Done())
				if err := reservation.Wait(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
