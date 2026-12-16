// Explicit retention keeps durable heads and named pins while enforcing budgets.
package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/dkropachev/universal-ai-sdk/data"
	"github.com/dkropachev/universal-ai-sdk/examples/data/internal/demo"
	"strings"
	"time"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, e := data.NewMemoryStore(data.StoreOptions{})
	demo.Check(e)
	defer store.Close()
	catalog, e := data.New(data.Options{Store: store, Namespace: "retention"})
	demo.Check(e)
	defer catalog.Close()
	policy := data.RetentionPolicy{Snapshots: data.SnapshotRetention{KeepLast: 0, Eviction: data.OldestFirst}, Sources: data.SourceRetention{EvidenceMode: data.CapturedEvidence}, Pins: data.PinPolicy{LeaseDuration: time.Minute, RenewEvery: 20 * time.Second}, Budget: data.RetentionBudget{MaxBytes: 32 << 10, OnFull: data.RejectGrowth}}
	durableSpec, e := demo.Spec()
	demo.Check(e)
	durableSpec.Retention = &policy
	durable, e := data.Define(catalog, durableSpec)
	demo.Check(e)
	cacheSpec, e := demo.Spec()
	demo.Check(e)
	cacheSpec.ID = "cached-rules"
	cacheSpec.Mode = data.Cache
	cacheSpec.Retention = &policy
	cached, e := data.Define(catalog, cacheSpec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	decisions, e := durable.For("pr")
	demo.Check(e)
	rules, e := cached.For("branch")
	demo.Check(e)
	first, e := demo.Publish(ctx, decisions, "first", demo.Put("decision", "original", 0))
	demo.Check(e)
	view, e := decisions.OpenSnapshot(ctx, first.PublishedSnapshot)
	demo.Check(e)
	pin, e := view.Pin(ctx, "release decision")
	demo.Check(e)
	demo.Check(view.Close())
	second, e := demo.Publish(ctx, decisions, "second", demo.Put("decision", "new", 1))
	demo.Check(e)
	rulePublication, e := demo.Publish(ctx, rules, "rules", demo.Put("rule", "go test ./...", 0))
	demo.Check(e)
	_, e = catalog.Collect(ctx)
	demo.Check(e)
	view, e = decisions.OpenSnapshot(ctx, first.PublishedSnapshot)
	demo.Check(e)
	demo.Check(view.Close())
	demo.Check(pin.Close())
	// End all worker/read leases before testing protection by storage mode alone.
	demo.Check(catalog.Close())
	catalog, e = data.New(data.Options{Store: store, Namespace: "retention"})
	demo.Check(e)
	defer catalog.Close()
	durable, e = data.Define(catalog, durableSpec)
	demo.Check(e)
	cached, e = data.Define(catalog, cacheSpec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	decisions, e = durable.For("pr")
	demo.Check(e)
	rules, e = cached.For("branch")
	demo.Check(e)
	report, e := catalog.Collect(ctx)
	demo.Check(e)
	if report.Snapshots < 1 {
		panic("unpinned history survived count rule")
	}
	view, e = decisions.Acquire(ctx, data.AcquireOptions{Freshness: data.CachedOnly})
	demo.Check(e)
	if view.Snapshot().ID != second.PublishedSnapshot {
		panic("durable current snapshot was not retained")
	}
	record, e := view.Get(ctx, "decision")
	demo.Check(e)
	if record.Value.Text != "new" || record.Revision != 2 {
		panic("durable current decision was not retained")
	}
	demo.Check(view.Close())
	if _, e = decisions.OpenSnapshot(ctx, first.PublishedSnapshot); !errors.Is(e, data.ErrNotFound) {
		panic("unpinned history remained readable")
	}
	if _, e = rules.OpenSnapshot(ctx, rulePublication.PublishedSnapshot); !errors.Is(e, data.ErrNotFound) {
		panic("unreferenced cache was not collected")
	}
	_, e = decisions.Submit(ctx, data.Proposal[demo.Value]{RequestKey: "too-large", Changes: []data.Change[demo.Value]{demo.Put("large", strings.Repeat("x", 64<<10), 0)}})
	if !errors.Is(e, data.ErrLimit) {
		panic("protected budget was not enforced")
	}
	fmt.Println("retention durable=protected named-pin=protected history=collected budget=rejected")
}
