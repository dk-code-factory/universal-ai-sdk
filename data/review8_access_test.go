package data

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

type advanceCollectionContext struct {
	context.Context
	catalog  *Catalog
	snapshot SnapshotID
	before   time.Time
	once     sync.Once
	between  func() error
	ran      bool
	err      error
}

func (c *advanceCollectionContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	acquired := false
	if err := c.catalog.options.Store.read(c.Context, func(st *storeState) error {
		if snapshot := st.Snapshots[c.snapshot]; snapshot != nil {
			acquired = snapshot.LastAccess.After(c.before)
		}
		return nil
	}); err != nil {
		return err
	}
	if acquired {
		c.once.Do(func() { c.ran = true; c.err = c.between() })
	}
	return c.Context.Err()
}

func TestAdvanceRetainsAcquiredPinThroughScopedOpen(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				spec.Retention = &policy
				role := ReaderPolicy()
				role.Scope = Scope{Labels: map[string]string{"team": "red"}}
				spec.Roles["reader"] = role
			})
			red := put("visible", "first", 0)
			red.Record.Scope = Scope{Labels: map[string]string{"team": "red"}}
			blue := put("hidden", "secret", 0)
			blue.Record.Scope = Scope{Labels: map[string]string{"team": "blue"}}
			initial := publish(t, instance, "first", red, blue)
			waitWorkerIdle(t, catalog, "proposal:"+string(initial.Submission.ID))
			access, err := instance.OpenAccess(ctx, AccessOptions{Role: "reader", Freshness: CachedOnly, Consistency: Pinned})
			if err != nil {
				t.Fatal(err)
			}
			defer access.Close()
			red = put("visible", "second", 1)
			red.Record.Scope = Scope{Labels: map[string]string{"team": "red"}}
			target := publish(t, instance, "second", red)
			waitWorkerIdle(t, catalog, "proposal:"+string(target.Submission.ID))
			var before time.Time
			if err = catalog.options.Store.read(ctx, func(st *storeState) error { before = st.Snapshots[target.PublishedSnapshot].LastAccess; return nil }); err != nil {
				t.Fatal(err)
			}
			hook := &advanceCollectionContext{Context: ctx, catalog: catalog, snapshot: target.PublishedSnapshot, before: before}
			hook.between = func() error {
				change := put("visible", "third", 2)
				change.Record.Scope = Scope{Labels: map[string]string{"team": "red"}}
				superseding := publish(t, instance, "third", change)
				waitWorkerIdle(t, catalog, "proposal:"+string(superseding.Submission.ID))
				_, err := catalog.Collect(ctx)
				return err
			}
			if err = access.Advance(hook, AcquireOptions{Freshness: CachedOnly}); err != nil {
				t.Fatal("advance lost acquired snapshot during publication/collection", err)
			}
			if !hook.ran || hook.err != nil {
				t.Fatal("handoff interleaving was not completed", hook.ran, hook.err)
			}
			view, err := access.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			record, err := view.Get(ctx, "visible")
			if err != nil || view.Snapshot().ID != target.PublishedSnapshot || record.Value.Text != "second" {
				view.Close()
				t.Fatal("advance did not retain exact acquired state", record, err)
			}
			if _, err = view.Get(ctx, "hidden"); !errors.Is(err, ErrNotFound) {
				view.Close()
				t.Fatal("advance widened scoped reads", err)
			}
			if err = view.Close(); err != nil {
				t.Fatal(err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				count := 0
				for _, pin := range st.Pins {
					if pin.Snapshot == target.PublishedSnapshot && pin.Name == "read" {
						count++
					}
				}
				if count != 1 {
					t.Errorf("temporary acquired pin leaked: %d", count)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if get(t, instance, "visible").Value.Text != "third" {
				t.Fatal("interleaving did not supersede target")
			}
			if err = access.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			expired, err := instance.OpenSnapshot(ctx, target.PublishedSnapshot)
			if expired != nil {
				expired.Close()
			}
			if !errors.Is(err, ErrNotFound) {
				t.Fatal("closed access retained historical target", err)
			}
		})
	}
}

func TestEmptyToolExportEnforcesEncodedArrayBound(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 2} {
		for _, nonempty := range []bool{false, true} {
			name := "one-byte/empty"
			if limit == 2 {
				name = "two-byte/empty"
			}
			if nonempty {
				name += "/filtered"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Limits.MaxExportBytes = limit })
				args := json.RawMessage(`{}`)
				if nonempty {
					publish(t, instance, "seed", put("record", "present", 0))
					args = json.RawMessage(`{"scope":{"labels":{"team":"absent"}}}`)
				}
				access, err := instance.OpenAccess(ctx, AccessOptions{Role: "reader", Freshness: CachedOnly})
				if err != nil {
					t.Fatal(err)
				}
				defer access.Close()
				tool, err := access.Tool(OpExport)
				if err != nil {
					t.Fatal(err)
				}
				result, err := tool.Execute(ctx, args)
				if limit == 1 {
					if !errors.Is(err, ErrLimit) {
						encoded, _ := json.Marshal(result)
						t.Fatal("empty result exceeded encoded export budget", string(encoded), err)
					}
					return
				}
				if err != nil {
					t.Fatal("exact empty-array bound was rejected", err)
				}
				encoded, err := json.Marshal(result)
				if err != nil || string(encoded) != "[]" || len(encoded) != limit {
					t.Fatal("unexpected empty wire result", string(encoded), err)
				}
			})
		}
	}
}
