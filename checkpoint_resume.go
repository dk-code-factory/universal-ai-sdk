package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"sync"
	"time"
)

// CheckpointRecoveryConfiguration seals current implementations and input channels
// for one preparation. Callbacks and clocks retain their ordinary caller-owned
// lifetimes; invalidate the reservation if their external policy changes.
type CheckpointRecoveryConfiguration struct {
	id         string
	options    collaborationOptions
	supervisor SupervisorOptions
	journal    *checkpointJournalOptions
}

// NewCheckpointRecoveryConfiguration copies configuration containers. Reusing the
// returned handle identifies the same configuration; another handle conflicts.
// Journal optionally narrows the original journal ceilings, never its history.
func NewCheckpointRecoveryConfiguration(options CheckpointCollaborationOptions, supervisor SupervisorOptions) *CheckpointRecoveryConfiguration {
	copied := checkpointCopyConfiguration(reflect.ValueOf(options)).Interface().(CheckpointCollaborationOptions)
	c := &CheckpointRecoveryConfiguration{id: newID(), options: collaborationOptions{CollaborationOptions: copied.CollaborationOptions, Pipeline: copied.Pipeline}, supervisor: checkpointCopyConfiguration(reflect.ValueOf(supervisor)).Interface().(SupervisorOptions)}
	if copied.Journal != nil {
		j := copied.Journal.private()
		c.journal = &j
	}
	return c
}

// WithReplacements seals a new configuration with current H1 callbacks. The new
// identity requires a separate preparation; the original handle stays unchanged.
func (c *CheckpointRecoveryConfiguration) WithReplacements(options ReplacementOptions) *CheckpointRecoveryConfiguration {
	if c == nil {
		return nil
	}
	copy := *c
	copy.id, copy.options.Replacements = newID(), &options
	return &copy
}

func checkpointCopyConfiguration(v reflect.Value) reflect.Value {
	if v.Type() == reflect.TypeOf((*Agent)(nil)) {
		return v // Retain the original owning handle and its finalizer lifetime.
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		x := reflect.New(v.Type().Elem())
		x.Elem().Set(checkpointCopyConfiguration(v.Elem()))
		return x
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !v.Field(i).CanInterface() {
				return v
			}
		}
		x := reflect.New(v.Type()).Elem()
		for i := 0; i < v.NumField(); i++ {
			x.Field(i).Set(checkpointCopyConfiguration(v.Field(i)))
		}
		return x
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		x := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			x.Index(i).Set(checkpointCopyConfiguration(v.Index(i)))
		}
		return x
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		x := reflect.MakeMapWithSize(v.Type(), v.Len())
		it := v.MapRange()
		for it.Next() {
			x.SetMapIndex(it.Key(), checkpointCopyConfiguration(it.Value()))
		}
		return x
	}
	return v // Functions, channels and host service interfaces retain identity.
}

// PrepareRecovery uses the common paused allocator with sealed current owners.
// It validates the same complete source and durability evidence as Prepare.
func (p *CheckpointPreparation) PrepareRecovery(ctx context.Context, request CheckpointPreparationRequest, configuration *CheckpointRecoveryConfiguration) (*Collaboration, CheckpointPreparationReceipt, error) {
	if configuration == nil || configuration.id == "" {
		return nil, CheckpointPreparationReceipt{}, checkpointFailure(errCheckpointInvalid, "recovery_configuration", nil)
	}
	return p.prepare(ctx, request, configuration)
}

// CheckpointRecoveryExclusion represents a host-held exclusion of EVERY runtime
// able to act under the old collaboration. Context must remain live until the
// recovered core closes. Release relinquishes that exclusion after shutdown.
// A store lock, local agent lease, source age or durability receipt is insufficient.
type CheckpointRecoveryExclusion struct {
	Context context.Context
	Release func()
}

// CheckpointRecoveryAuthority seals one explicit host authorization and exclusion
// acquisition. The callback must actually fence/stop the old runtime, including
// post-cut actions whose evidence is absent. It runs outside all SDK locks/slots.
type CheckpointRecoveryAuthority struct {
	id      string
	acquire func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error)
}

func NewCheckpointRecoveryAuthority(acquire func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error)) *CheckpointRecoveryAuthority {
	return &CheckpointRecoveryAuthority{id: newID(), acquire: acquire}
}

// CheckpointResumeRequest repeats the exact prepared source, bindings and current
// policy identities. Native conversation resume remains an unsupported opt-in.
type CheckpointResumeRequest struct {
	ID            string
	Preparation   CheckpointPreparationReceipt
	Bindings      []CheckpointBinding
	Policies      []CheckpointPolicyRequirement
	Configuration *CheckpointRecoveryConfiguration
	Authority     *CheckpointRecoveryAuthority
	NativeResume  bool
}

// CheckpointResumeReceipt is one bounded in-memory activation receipt, never a
// durability receipt or permission to continue imported unfinished work.
type CheckpointResumeReceipt struct {
	id, digest, incarnation string
	source                  *Checkpoint
}

func (r CheckpointResumeReceipt) ID() string            { return r.id }
func (r CheckpointResumeReceipt) RequestDigest() string { return r.digest }
func (r CheckpointResumeReceipt) Incarnation() string   { return r.incarnation }
func (r CheckpointResumeReceipt) Source() *Checkpoint   { return r.source }

type checkpointResumeAttempt struct {
	digest  string
	done    chan struct{}
	receipt CheckpointResumeReceipt
	err     error
}

// Resume commits a complete rebound cohort and blocked original history through
// the common C3 final transaction. Only normal NEW intake starts after commit;
// historical callbacks, outcomes, native intents and effects are never replayed.
func (r *CheckpointReservation) Resume(ctx context.Context, request CheckpointResumeRequest) (CheckpointResumeReceipt, error) {
	bad := func(kind error, op string) (CheckpointResumeReceipt, error) {
		return CheckpointResumeReceipt{}, checkpointFailure(kind, op, nil)
	}
	if r == nil || r.owner == nil || ctx == nil || !checkpointRecordLabel(request.ID) || request.Configuration == nil || request.Authority == nil || request.Authority.acquire == nil {
		return bad(errCheckpointInvalid, "resume_request")
	}
	ids, err := checkpointNormalizeRequirements(request.Policies)
	if err != nil {
		return CheckpointResumeReceipt{}, err
	}
	bindings := append([]CheckpointBinding(nil), request.Bindings...)
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].Participant < bindings[j].Participant })
	identity := checkpointPreparationIdentity{ID: request.ID, ArtifactDigest: request.Preparation.digest, Configuration: request.Configuration.id + ":" + request.Authority.id, Policies: ids}
	for _, b := range bindings {
		if b.Agent == nil || b.Agent.c == nil {
			return bad(errCheckpointInvalid, "resume_binding")
		}
		identity.Bindings = append(identity.Bindings, checkpointBindingIdentity{b.Participant, b.SourceAgentID, b.Agent.c.id})
	}
	raw, _ := json.Marshal(struct {
		Request checkpointPreparationIdentity
		Native  bool
	}{identity, request.NativeResume})
	if len(raw) > 64<<10 {
		return bad(errCheckpointLimit, "resume_request_bytes")
	}
	digest := checkpointDigest(raw)
	p := r.owner
	p.mu.Lock()
	if a := p.resume; a != nil {
		p.mu.Unlock()
		if a.digest != digest {
			return bad(errCheckpointConflict, "resume_identity")
		}
		select {
		case <-ctx.Done():
			return CheckpointResumeReceipt{}, ctx.Err()
		case <-a.done:
			return a.receipt, a.err
		}
	}
	if p.configuration != request.Configuration || request.Preparation != p.receipt || !checkpointSameBindings(bindings, r.bindings) {
		p.mu.Unlock()
		return bad(errCheckpointConflict, "resume_preparation")
	}
	a := &checkpointResumeAttempt{digest: digest, done: make(chan struct{})}
	p.resume = a
	p.mu.Unlock()
	receipt, err := r.resume(ctx, request, ids, digest)
	if err != nil {
		_ = r.Close()
	}
	p.mu.Lock()
	a.receipt, a.err = receipt, err
	close(a.done)
	p.mu.Unlock()
	return receipt, err
}

func checkpointSameBindings(a, b []CheckpointBinding) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (r *CheckpointReservation) resume(ctx context.Context, request CheckpointResumeRequest, policies []CheckpointPolicyRequirement, digest string) (CheckpointResumeReceipt, error) {
	fail := func(err error) (CheckpointResumeReceipt, error) { return CheckpointResumeReceipt{}, err }
	if request.NativeResume {
		return fail(&Error{Kind: ErrUnsupportedFeature, Operation: "checkpoint_native_resume"})
	}
	if err := r.Wait(ctx); err != nil {
		return fail(err)
	}
	authority, err := r.stageAuthority(ctx, r.owner.recoveryOptions, policies)
	if err != nil {
		return fail(err)
	}
	av, err := authority.snapshot()
	if err != nil {
		return fail(err)
	}
	p := r.owner
	source, limits := request.Preparation.source, p.readLimits
	raw := source.candidate.envelope.Payload
	history, err := checkpointStageHistory(raw, limits)
	if err != nil {
		return fail(err)
	}
	physical, err := checkpointStagePhysical(raw, limits)
	if err != nil {
		return fail(err)
	}
	owners, err := physical.canonical()
	if err != nil {
		return fail(err)
	}
	at := time.Now()
	if p.core.limitClock != nil {
		at = p.core.limitClock.Now()
	}
	now, err := checkpointTime(at)
	if err != nil {
		return fail(err)
	}
	bounds := checkpointRecoveryBounds{Journal: request.Configuration.journal}
	for _, capacity := range av.Configuration.Capacities {
		if capacity.Value > 0 {
			bounds.Capacities = append(bounds.Capacities, capacity)
		}
	}
	for _, timeout := range av.Configuration.Timeouts {
		if timeout.Nanoseconds > 0 {
			bounds.Timeouts = append(bounds.Timeouts, timeout)
		}
	}
	lifetime, err := checkpointStageLifetime(raw, limits, now, bounds)
	if err != nil {
		return fail(err)
	}
	lv, err := lifetime.snapshot()
	if err != nil {
		return fail(err)
	}
	hv, err := history.snapshot()
	if err != nil {
		return fail(err)
	}
	p.core.mu.Lock()
	draft, err := checkpointRecoveryDraft(p.core, av, hv, lv, owners)
	p.core.mu.Unlock()
	if err != nil {
		return fail(err)
	}
	defer draft.close()
	view := r.view
	view.Candidates = append([]CheckpointReservedCandidate(nil), view.Candidates...)
	for i := range view.Candidates {
		view.Candidates[i].Catalog = copyReplacementRecord(ReplacementRecord{Catalog: view.Candidates[i].Catalog}).Catalog
	}
	acquireContext, cancelAcquire := context.WithCancel(ctx)
	stopAcquire := context.AfterFunc(r.context, cancelAcquire)
	exclusion, err := request.Authority.acquire(acquireContext, view)
	stopAcquire()
	keep := false
	var once sync.Once
	release := func() {
		once.Do(func() {
			cancelAcquire()
			if exclusion.Release != nil {
				exclusion.Release()
			}
		})
	}
	defer func() {
		if !keep {
			release()
		}
	}()
	if err != nil {
		return fail(err)
	}
	if exclusion.Context == nil || exclusion.Release == nil {
		return fail(checkpointFailure(errCheckpointInvalid, "resume_exclusion", nil))
	}
	receipt := CheckpointResumeReceipt{request.ID, digest, newID(), source}
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.core
	h.mu.Lock()
	defer h.mu.Unlock()
	controllers := map[string]*controller{}
	for _, c := range r.controllers {
		controllers[c.id] = c
	}
	_, finish := h.coordinatorFinalTransactionLocked(controllers)
	defer finish()
	err = func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := exclusion.Context.Err(); err != nil {
			return err
		}
		if err := r.currentLocked(); err != nil {
			return err
		}
		if err := draft.commitLocked(ctx, exclusion.Context, r, receipt, av, lv); err != nil {
			return err
		}
		keep = true
		go func() {
			select {
			case <-exclusion.Context.Done():
				_ = h.Close()
			case <-h.done:
			}
			<-h.done
			release()
		}()
		return nil
	}()
	if err != nil {
		return fail(err)
	}
	return receipt, nil
}
