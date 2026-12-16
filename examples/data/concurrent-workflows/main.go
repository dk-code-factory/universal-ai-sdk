// Two local processes use the durable store, then demonstrate read consistency.
package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/dkropachev/universal-ai-sdk/data"
	"github.com/dkropachev/universal-ai-sdk/examples/data/internal/demo"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

func open(ctx context.Context, dir string) (*data.Store, *data.Catalog, *data.Instance[string, demo.Value]) {
	store, e := data.OpenFileStore(ctx, dir, data.StoreOptions{})
	demo.Check(e)
	catalog, e := data.New(data.Options{Store: store, Namespace: "workflows"})
	demo.Check(e)
	spec, e := demo.Spec()
	demo.Check(e)
	spec.Retention = &data.RetentionPolicy{Snapshots: data.SnapshotRetention{KeepLast: 0}, Sources: data.SourceRetention{EvidenceMode: data.CapturedEvidence}, Pins: data.PinPolicy{LeaseDuration: time.Minute, RenewEvery: 20 * time.Second}, Budget: data.RetentionBudget{MaxBytes: 512 << 20, OnFull: data.RejectGrowth}}
	spec.Inputs = []data.Input[string, demo.Value]{{ID: "shared-build", Revision: "1",
		Sources: func(context.Context, string, data.SourceSelection) ([]data.SourceBinding, error) { return nil, nil },
		Ingest: data.IngestorFunc[string, demo.Value](func(context.Context, data.IngestRequest[string, demo.Value]) (data.Proposal[demo.Value], error) {
			return data.Proposal[demo.Value]{Changes: []data.Change[demo.Value]{demo.Put("shared-build", "built once across processes", 0)}}, nil
		}),
	}}
	pipeline, e := data.Define(catalog, spec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	instance, e := pipeline.For("shared")
	demo.Check(e)
	return store, catalog, instance
}
func waitFiles(ctx context.Context, directory, prefix string) {
	for {
		_, first := os.Stat(filepath.Join(directory, prefix+"a"))
		_, second := os.Stat(filepath.Join(directory, prefix+"b"))
		if first == nil && second == nil {
			return
		}
		select {
		case <-ctx.Done():
			panic(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if len(os.Args) == 4 && os.Args[1] == "child" {
		store, catalog, instance := open(ctx, os.Args[2])
		defer store.Close()
		defer catalog.Close()
		run, e := instance.Refresh(ctx, data.RefreshOptions{})
		demo.Check(e)
		outcome, e := run.Wait(ctx)
		demo.Check(e)
		if outcome.Status != data.RunSucceeded {
			panic("shared build failed")
		}
		demo.Check(os.WriteFile(filepath.Join(os.Args[2], "receipt-"+os.Args[3]), []byte(run.ID()), 0600))
		// Both processes capture before either makes an external write that changes the build identity.
		waitFiles(ctx, os.Args[2], "receipt-")
		_, e = demo.Publish(ctx, instance, os.Args[3], demo.Put(os.Args[3], "from process", 0))
		demo.Check(e)
		demo.Check(os.WriteFile(filepath.Join(os.Args[2], "published-"+os.Args[3]), []byte("done"), 0600))
		waitFiles(ctx, os.Args[2], "published-")
		return
	}
	directory, e := os.MkdirTemp("", "data-concurrent-")
	demo.Check(e)
	defer os.RemoveAll(directory)
	directory = filepath.Join(directory, "store")
	var wg sync.WaitGroup
	failures := make(chan error, 2)
	for _, key := range []string{"a", "b"} {
		key := key
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.CommandContext(ctx, os.Args[0], "child", directory, key)
			if b, e := cmd.CombinedOutput(); e != nil {
				failures <- fmt.Errorf("%v: %s", e, b)
			}
		}()
	}
	wg.Wait()
	close(failures)
	for e := range failures {
		demo.Check(e)
	}
	first, e := os.ReadFile(filepath.Join(directory, "receipt-a"))
	demo.Check(e)
	second, e := os.ReadFile(filepath.Join(directory, "receipt-b"))
	demo.Check(e)
	if string(first) == "" || string(first) != string(second) {
		panic("duplicate refresh did not share a build")
	}
	store, catalog, instance := open(ctx, directory)
	defer store.Close()
	defer catalog.Close()
	handles := []*data.Access[string, demo.Value]{}
	for _, mode := range []data.ReadConsistency{data.Pinned, data.ReadYourWrites, data.Latest} {
		access, e := instance.OpenAccess(ctx, data.AccessOptions{Role: "editor", Consistency: mode})
		demo.Check(e)
		defer access.Close()
		handles = append(handles, access)
	}
	view, e := handles[0].Acquire(ctx)
	demo.Check(e)
	snapshot := view.Snapshot().ID
	pin, e := view.Pin(ctx, "workflow evidence")
	demo.Check(e)
	defer pin.Close()
	old, e := view.Get(ctx, "a")
	demo.Check(e)
	demo.Check(view.Close())
	_, e = demo.Publish(ctx, instance, "update", demo.Put("a", "updated", old.Revision))
	demo.Check(e)
	if _, e = instance.Submit(ctx, data.Proposal[demo.Value]{RequestKey: "stale", Changes: []data.Change[demo.Value]{demo.Put("a", "stale writer", old.Revision)}}); !errors.Is(e, data.ErrConflict) {
		panic("stale writer accepted")
	}
	for index, access := range handles {
		read, e := access.Acquire(ctx)
		demo.Check(e)
		record, e := read.Get(ctx, "a")
		demo.Check(e)
		demo.Check(read.Close())
		if index == 2 && record.Value.Text != "updated" || index < 2 && record.Value.Text == "updated" {
			panic("read mode changed unexpectedly")
		}
	}
	// Release competing read pins so only the named pin protects this history.
	for _, access := range handles {
		demo.Check(access.Close())
	}
	_, e = catalog.Collect(ctx)
	demo.Check(e)
	retained, e := instance.OpenSnapshot(ctx, snapshot)
	demo.Check(e)
	record, e := retained.Get(ctx, "a")
	demo.Check(e)
	if record.Revision != old.Revision {
		panic("named pin did not preserve history")
	}
	demo.Check(retained.Close())
	demo.Check(pin.Close())
	_, e = catalog.Collect(ctx)
	demo.Check(e)
	if discarded, err := instance.OpenSnapshot(ctx, snapshot); !errors.Is(err, data.ErrNotFound) {
		if discarded != nil {
			_ = discarded.Close()
		}
		panic("unreferenced history was not collected")
	}
	fmt.Println("concurrent-workflows processes=2 records=3 shared_build=true modes=3 stale=rejected pin=protected")
}
