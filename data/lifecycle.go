package data

import (
	"context"
	"time"
)

// LifecycleKind identifies a host-observed lifecycle transition. The SDK never
// polls an external service or derives these transitions from a data key.
type LifecycleKind string

const (
	PRClosed          LifecycleKind = "pr_closed"
	BranchDeleted     LifecycleKind = "branch_deleted"
	WorkflowCompleted LifecycleKind = "workflow_completed"
	ReleaseRetired    LifecycleKind = "release_retired"
)

// LifecycleArchival makes unprotected history eligible at OccurredAt+grace.
// The zero value disables archival. An empty Grace requires an empty Revision
// and zero MaxEvents. Enabled policies require a nonempty Revision and positive
// MaxEvents: the maximum lifetime event receipts per exact key.
// Changing Revision requires a new event before the new policy can archive data.
type LifecycleArchival struct {
	Revision  string
	Grace     map[LifecycleKind]time.Duration
	MaxEvents int
}

// LifecycleEvent belongs to the receiving instance's exact namespace/pipeline/key.
// Sequence is a positive, host-assigned order across all event kinds for that key.
// ID identifies one immutable event; exact retries are idempotent. Reactivate
// cancels archival until a later closing event, without restoring deleted history.
// OccurredAt is the host's timestamp; future events cannot expire grace early.
type LifecycleEvent struct {
	ID             string
	Sequence       uint64
	PolicyRevision string
	Kind           LifecycleKind
	OccurredAt     time.Time
	Reactivate     bool
}

type storedLifecycle struct {
	CurrentEpoch uint64 `json:"CurrentEpoch,omitempty"`
	Address      Address
	Current      LifecycleEvent
	Events       map[string]LifecycleEvent
}
type storedDurablePin struct {
	Address  Address
	Snapshot SnapshotID
	Name     string
}

func validLifecycleKind(kind LifecycleKind) bool {
	return kind == PRClosed || kind == BranchDeleted || kind == WorkflowCompleted || kind == ReleaseRetired
}
func validateLifecycle(p LifecycleArchival) error {
	if len(p.Grace) == 0 {
		if p.Revision != "" || p.MaxEvents != 0 {
			return ErrInvalidConfig
		}
		return nil
	}
	if !validText(p.Revision) || p.MaxEvents <= 0 {
		return ErrInvalidConfig
	}
	for kind, grace := range p.Grace {
		if !validLifecycleKind(kind) || grace < 0 {
			return ErrInvalidConfig
		}
	}
	return nil
}
func bumpLifecycleVersion(d *storedDefinition) error {
	if d.LifecycleVersion == ^uint64(0) {
		return ErrLimit
	}
	d.LifecycleVersion++
	return nil
}

// RecordLifecycle records a host event atomically. A conflicting ID or sequence
// returns ErrConflict. An unknown event for a different policy revision returns
// ErrStale; exact retries remain accepted after policy changes or receipt limits.
// Lower sequences are receipted but do not supersede Current. When MaxEvents or
// storage/budget capacity is exhausted, ErrLimit leaves the entire state intact.
func (i *Instance[K, T]) RecordLifecycle(ctx context.Context, event LifecycleEvent) error {
	if err := i.pipeline.catalog.check(); err != nil {
		return err
	}
	if !validText(event.ID) || event.Sequence == 0 || !validText(event.PolicyRevision) || !validLifecycleKind(event.Kind) || event.OccurredAt.IsZero() || event.OccurredAt.Year() < 1 || event.OccurredAt.Year() > 9999 {
		return ErrInvalidConfig
	}
	event.OccurredAt = event.OccurredAt.UTC()
	return i.pipeline.catalog.options.Store.update(ctx, func(st *storeState) error {
		key := addressKey(i.address)
		state := st.Lifecycle[key]
		if state != nil {
			if old, ok := state.Events[event.ID]; ok {
				if digest(old) != digest(event) {
					return ErrConflict
				}
				return nil
			}
			for _, old := range state.Events {
				if old.Sequence == event.Sequence {
					return ErrConflict
				}
			}
		}
		definitionKey := definitionKey(i.address.Namespace, i.address.PipelineID)
		definition := st.Definitions[definitionKey]
		policy := definition.Retention.Lifecycle
		if event.PolicyRevision != policy.Revision {
			return ErrStale
		}
		if _, ok := policy.Grace[event.Kind]; !ok {
			return ErrInvalidConfig
		}
		if state == nil {
			state = &storedLifecycle{Address: i.address, Events: map[string]LifecycleEvent{}}
			st.Lifecycle[key] = state
		}
		if len(state.Events) >= policy.MaxEvents {
			return ErrLimit
		}
		state.Events[event.ID] = event
		if event.Sequence > state.Current.Sequence {
			state.Current = event
			state.CurrentEpoch = definition.LifecycleEpoch
			if err := bumpLifecycleVersion(&definition); err != nil {
				return err
			}
			st.Definitions[definitionKey] = definition
		}
		// Recording an event never evicts data to make room for its own receipt.
		if max := definition.Retention.Budget.MaxBytes; max > 0 && pipelineBytes(st, i.address) > max {
			return ErrLimit
		}
		return nil
	})
}

func lifecycleEligible(st *storeState, address Address, now time.Time) bool {
	state := st.Lifecycle[addressKey(address)]
	if state == nil || state.Address != address || state.Current.Reactivate {
		return false
	}
	definition := st.Definitions[definitionKey(address.Namespace, address.PipelineID)]
	policy := definition.Retention.Lifecycle
	grace, ok := policy.Grace[state.Current.Kind]
	// Compare time values instead of subtracting timestamps into a duration;
	// this also preserves the inclusive boundary for timestamps centuries apart.
	return ok && state.CurrentEpoch == definition.LifecycleEpoch && state.Current.PolicyRevision == policy.Revision && !now.Before(state.Current.OccurredAt.Add(grace))
}

// PinSnapshot durably retains an exact snapshot and its evidence. Name is scoped
// to this instance. Repeating a name/snapshot pair is idempotent; rebinding an
// existing name returns ErrConflict. Only UnpinSnapshot releases this pin.
func (i *Instance[K, T]) PinSnapshot(ctx context.Context, snapshot SnapshotID, name string) error {
	if err := i.pipeline.catalog.check(); err != nil {
		return err
	}
	if !validText(name) {
		return ErrInvalidKey
	}
	return i.pipeline.catalog.options.Store.update(ctx, func(st *storeState) error {
		key := digest([]string{addressKey(i.address), name})
		if old, ok := st.DurablePins[key]; ok {
			if old.Address != i.address || old.Snapshot != snapshot || old.Name != name {
				return ErrConflict
			}
			return nil
		}
		s := st.Snapshots[snapshot]
		if s == nil || s.Info.Address != i.address {
			return ErrNotFound
		}
		definitionKey := definitionKey(i.address.Namespace, i.address.PipelineID)
		definition := st.Definitions[definitionKey]
		st.DurablePins[key] = storedDurablePin{Address: i.address, Snapshot: snapshot, Name: name}
		if err := bumpLifecycleVersion(&definition); err != nil {
			return err
		}
		st.Definitions[definitionKey] = definition
		if max := definition.Retention.Budget.MaxBytes; max > 0 && pipelineBytes(st, i.address) > max {
			return ErrLimit
		}
		return nil
	})
}

// UnpinSnapshot explicitly releases a named durable pin. Missing names succeed.
func (i *Instance[K, T]) UnpinSnapshot(ctx context.Context, name string) error {
	if err := i.pipeline.catalog.check(); err != nil {
		return err
	}
	if !validText(name) {
		return ErrInvalidKey
	}
	return i.pipeline.catalog.options.Store.update(ctx, func(st *storeState) error {
		key := digest([]string{addressKey(i.address), name})
		if _, ok := st.DurablePins[key]; !ok {
			return nil
		}
		delete(st.DurablePins, key)
		definitionKey := definitionKey(i.address.Namespace, i.address.PipelineID)
		definition := st.Definitions[definitionKey]
		if err := bumpLifecycleVersion(&definition); err != nil {
			return err
		}
		st.Definitions[definitionKey] = definition
		return nil
	})
}
