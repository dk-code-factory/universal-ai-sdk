package data

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCaptureAdmissionSurvivesCollectedBase(t *testing.T) {
	t.Parallel()
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var captures, slowIngestions atomic.Int32
			var slowCurrent atomic.Value
			slowCurrent.Store("")
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				spec.Retention = &policy
				for _, key := range []string{"changing", "constant"} {
					key := key
					spec.Inputs = append(spec.Inputs, Input[string, testValue]{ID: key, Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
						return []SourceBinding{{ID: key, Source: admissionSource(func(ctx context.Context, _ CaptureRequest) (SourceRevision, error) {
							value := "constant"
							if key == "changing" {
								switch captures.Add(1) {
								case 1:
									value = "seed"
								case 2:
									close(entered)
									select {
									case <-release:
									case <-ctx.Done():
										return SourceRevision{}, ctx.Err()
									}
									value = "slow"
								default:
									value = "fast"
								}
							}
							return SourceRevision{Identity: "test://" + key, URI: "test://" + key, Content: []byte(value)}, nil
						})}}, nil
					}, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
						value := string(r.Sources[0].Content)
						if value == "slow" {
							slowIngestions.Add(1)
							current, err := r.Current.Get(ctx, "changing")
							if err != nil {
								return Proposal[testValue]{}, err
							}
							slowCurrent.Store(current.Value.Text)
						}
						return Proposal[testValue]{Changes: []Change[testValue]{put(key, value, 0)}}, nil
					})})
				}
			})
			seed, err := instance.Refresh(ctx, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			first := waitRun(t, seed)
			waitWorkerIdle(t, catalog, "run:"+string(seed.ID()))
			type result struct {
				run *Run
				err error
			}
			resumed := make(chan result, 1)
			go func() {
				options := RefreshOptions{RequestKey: "slow-capture"}
				if partial {
					options.InputIDs = []string{"changing"}
				}
				run, err := instance.Refresh(ctx, options)
				resumed <- result{run, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("capture gate", ctx.Err())
			}
			fast, err := instance.Refresh(ctx, RefreshOptions{InputIDs: []string{"changing"}})
			if err != nil {
				t.Fatal(err)
			}
			second := waitRun(t, fast)
			waitWorkerIdle(t, catalog, "run:"+string(fast.ID()))
			if first.Snapshot == second.Snapshot {
				t.Fatal("concurrent publication did not advance snapshot")
			}
			if _, err = catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Snapshots[first.Snapshot] != nil {
					t.Error("test did not collect sampled capture base")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			unblock()
			var delayed result
			select {
			case delayed = <-resumed:
			case <-ctx.Done():
				t.Fatal("resumed refresh", ctx.Err())
			}
			if delayed.err != nil {
				t.Fatal(delayed.err)
			}
			outcome, err := delayed.run.Wait(ctx)
			if err != nil || outcome.Status != RunSucceeded {
				t.Fatal("refresh admitted an unavailable capture base", outcome, err)
			}
			if slowIngestions.Load() != 1 || slowCurrent.Load().(string) != "fast" {
				t.Fatal("ingestion did not use current accepted base", slowIngestions.Load(), slowCurrent.Load())
			}
			view, err := instance.OpenSnapshot(ctx, outcome.Snapshot)
			if err != nil {
				t.Fatal(err)
			}
			record, err := view.Get(ctx, "changing")
			_ = view.Close()
			if err != nil || record.Value.Text != "slow" {
				t.Fatal("late build history missing", record, err)
			}
			if current := get(t, instance, "changing"); current.Value.Text != "fast" {
				t.Fatal("late capture moved current selector backward", current)
			}
		})
	}
}
