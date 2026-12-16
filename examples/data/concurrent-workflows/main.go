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
	pipeline, e := data.Define(catalog, spec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	instance, e := pipeline.For("shared")
	demo.Check(e)
	return store, catalog, instance
}
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if len(os.Args) == 4 && os.Args[1] == "child" {
		store, catalog, instance := open(ctx, os.Args[2])
		defer store.Close()
		defer catalog.Close()
		_, e := demo.Publish(ctx, instance, os.Args[3], demo.Put(os.Args[3], "from process", 0))
		demo.Check(e)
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
	fmt.Println("concurrent-workflows processes=2 records=2 modes=3 stale=rejected pin=protected")
}
