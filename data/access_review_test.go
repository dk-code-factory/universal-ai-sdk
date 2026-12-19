package data

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"
)

// Collect at the next context check after Acquire has updated its snapshot's
// access timestamp. That is the ownership handoff to the scoped access view.
// No call-count, sleeps, expired leases or production scheduling hooks are used.
type collectAfterAcquireContext struct {
	context.Context
	store     *Store
	catalog   *Catalog
	snapshot  SnapshotID
	before    time.Time
	once      sync.Once
	collected bool
	err       error
}

func (c *collectAfterAcquireContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	var acquired bool
	err := c.store.read(context.Background(), func(st *storeState) error {
		if s := st.Snapshots[c.snapshot]; s != nil {
			acquired = s.LastAccess.After(c.before)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if acquired {
		c.once.Do(func() { c.collected = true; _, c.err = c.catalog.Collect(c.Context) })
	}
	return c.Context.Err()
}
func TestOpenAccessRetainsAcquiredPinThroughScopedOpen(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Cache, Ephemeral, Durable} {
		t.Run(string(mode), func(t *testing.T) {
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				spec.Retention = &policy
				role := ReaderPolicy()
				role.Scope = Scope{Labels: map[string]string{"team": "red"}}
				spec.Roles["reader"] = role
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			initial, err := i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
			if err != nil {
				t.Fatal(err)
			}
			id := initial.Snapshot().ID
			if err = initial.Close(); err != nil {
				t.Fatal(err)
			}
			var before time.Time
			if err = c.options.Store.read(ctx, func(st *storeState) error { before = st.Snapshots[id].LastAccess; return nil }); err != nil {
				t.Fatal(err)
			}
			hook := &collectAfterAcquireContext{Context: ctx, store: c.options.Store, catalog: c, snapshot: id, before: before}
			access, err := i.OpenAccess(hook, AccessOptions{Role: "reader", Freshness: CachedOnly})
			if err != nil {
				t.Fatalf("scoped open after collection: %v", err)
			}
			defer access.Close()
			if !hook.collected || hook.err != nil {
				t.Fatalf("handoff collection not completed: ran=%v err=%v", hook.collected, hook.err)
			}
			if got := access.view.Snapshot().ID; got != id {
				t.Fatalf("snapshot changed: got %s want %s", got, id)
			}
			if !reflect.DeepEqual(access.view.scope, Scope{Labels: map[string]string{"team": "red"}}) {
				t.Fatalf("scope lost: %+v", access.view.scope)
			}
			if err = c.options.Store.read(ctx, func(st *storeState) error {
				count := 0
				for _, pin := range st.Pins {
					if pin.Snapshot == id && pin.Name == "read" {
						count++
					}
				}
				if count != 1 {
					t.Errorf("temporary pin leaked: got %d snapshot pins", count)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err = access.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if err = c.options.Store.read(ctx, func(st *storeState) error {
				exists := st.Snapshots[id] != nil
				if exists != (mode == Durable) {
					t.Errorf("post-close collection: exists=%v mode=%s", exists, mode)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
