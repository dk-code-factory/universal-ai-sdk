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
	_, e = demo.Publish(ctx, decisions, "second", demo.Put("decision", "new", 1))
	demo.Check(e)
	_, e = demo.Publish(ctx, rules, "rules", demo.Put("rule", "go test ./...", 0))
	demo.Check(e)
	_, e = catalog.Collect(ctx)
	demo.Check(e)
	view, e = decisions.OpenSnapshot(ctx, first.PublishedSnapshot)
	demo.Check(e)
	demo.Check(view.Close())
	demo.Check(pin.Close())
	report, e := catalog.Collect(ctx)
	demo.Check(e)
	if report.Snapshots < 1 {
		panic("unpinned history survived count rule")
	}
	_, e = decisions.Submit(ctx, data.Proposal[demo.Value]{RequestKey: "too-large", Changes: []data.Change[demo.Value]{demo.Put("large", strings.Repeat("x", 64<<10), 0)}})
	if !errors.Is(e, data.ErrLimit) {
		panic("protected budget was not enforced")
	}
	fmt.Println("retention durable=protected named-pin=protected history=collected budget=rejected")
}
