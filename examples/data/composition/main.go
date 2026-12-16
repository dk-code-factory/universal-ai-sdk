// Deterministic mapping retains the upstream snapshot in downstream provenance.
package main

import (
	"context"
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
	catalog, e := data.New(data.Options{Store: store, Namespace: "composition"})
	demo.Check(e)
	defer catalog.Close()
	rawSpec, e := demo.Spec()
	demo.Check(e)
	rawSpec.ID = "raw"
	raw, e := data.Define(catalog, rawSpec)
	demo.Check(e)
	upstream, e := raw.For("repository")
	demo.Check(e)
	mappedSpec, e := demo.Spec()
	demo.Check(e)
	mappedSpec.ID = "mapped"
	mappedSpec.Inputs = []data.Input[string, demo.Value]{{ID: "upstream", Revision: "1", Sources: func(context.Context, string, data.SourceSelection) ([]data.SourceBinding, error) {
		return []data.SourceBinding{{ID: "accepted", Source: data.PipelineSource(upstream, data.AcquireOptions{Freshness: data.CachedOnly})}}, nil
	}, Ingest: data.IngestorFunc[string, demo.Value](func(ctx context.Context, r data.IngestRequest[string, demo.Value]) (data.Proposal[demo.Value], error) {
		captured := r.Sources[0].Upstream
		if captured == nil {
			return data.Proposal[demo.Value]{}, fmt.Errorf("missing upstream identity")
		}
		view, e := upstream.OpenSnapshot(ctx, captured.ID)
		if e != nil {
			return data.Proposal[demo.Value]{}, e
		}
		defer view.Close()
		out := data.Proposal[demo.Value]{}
		e = view.Export(ctx, data.Query{}, func(record data.Record[demo.Value]) error {
			out.Changes = append(out.Changes, demo.Put(record.Key, strings.ToUpper(record.Value.Text), 0))
			return nil
		})
		if e != nil {
			return out, e
		}
		return out, nil
	})}}
	mapped, e := data.Define(catalog, mappedSpec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	_, e = demo.Publish(ctx, upstream, "seed", demo.Put("rule", "run tests", 0))
	demo.Check(e)
	downstream, e := mapped.For("repository")
	demo.Check(e)
	view, e := downstream.Acquire(ctx, data.AcquireOptions{})
	demo.Check(e)
	defer view.Close()
	record, e := view.Get(ctx, "rule")
	demo.Check(e)
	if record.Value.Text != "RUN TESTS" || len(record.Sources) != 1 {
		panic(record)
	}
	fmt.Printf("composition value=%q upstream-evidence=%d\n", record.Value.Text, len(view.Snapshot().Manifest.Bindings))
}
