package data

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type runResultGateContract struct {
	Contract[testValue]
	beforeDecode func()
}

func (c runResultGateContract) Decode(raw json.RawMessage) (testValue, error) {
	if c.beforeDecode != nil {
		c.beforeDecode()
	}
	return c.Contract.Decode(raw)
}

func TestPendingRunRetainsPublishedResult(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			entered := make(chan SnapshotID, 1)
			var blocked atomic.Bool
			var store *Store
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				spec.Retention = &policy
				spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://pending-result", URI: "test://pending-result", Content: []byte("result")}})}
				spec.Contract = runResultGateContract{spec.Contract, func() {
					var result SnapshotID
					if store == nil || blocked.Load() {
						return
					}
					if err := store.read(ctx, func(st *storeState) error {
						for _, run := range st.Runs {
							if run.Outcome.Status == RunRunning && run.Outcome.Snapshot != "" {
								result = run.Outcome.Snapshot
							}
						}
						return nil
					}); err != nil || result == "" || !blocked.CompareAndSwap(false, true) {
						return
					}
					entered <- result
					select {
					case <-release:
					case <-ctx.Done():
					}
				}}
			})
			store = c.options.Store
			run, err := i.Refresh(ctx, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			var result SnapshotID
			select {
			case result = <-entered:
			case <-ctx.Done():
				t.Fatal("ingestion did not reach published-result handoff", ctx.Err())
			}
			if status, err := run.Status(ctx); err != nil || status != RunRunning {
				t.Fatal("handoff did not retain running state", status, err)
			}
			if _, err := c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if err := store.read(ctx, func(st *storeState) error {
				if st.Snapshots[result] == nil {
					t.Error("collection removed published result of pending run")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			unblock()
			outcome, err := run.Wait(ctx)
			if err != nil || outcome.Status != RunSucceeded || outcome.Snapshot != result {
				t.Fatal("run result", outcome, err)
			}
			view, err := i.OpenSnapshot(ctx, outcome.Snapshot)
			if err != nil {
				t.Fatal("successful run result unavailable", err)
			}
			if record, err := view.Get(ctx, "derived"); err != nil || record.Value.Text != "result" {
				t.Fatal("published record unavailable", record, err)
			}
			if err := view.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type runResultCollectionContext struct {
	context.Context
	collect func() error
}

func (c runResultCollectionContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	if err := c.collect(); err != nil {
		return err
	}
	return c.Context.Err()
}

func TestRequireCurrentRetainsCompletedResultThroughOpen(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		t.Run(string(mode), func(t *testing.T) {
			base, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				spec.Retention = &policy
				spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://completed-result", URI: "test://completed-result", Content: []byte("result")}})}
			})
			var collected atomic.Bool
			ctx := runResultCollectionContext{base, func() error {
				if collected.Load() {
					return nil
				}
				complete := false
				if err := c.options.Store.read(base, func(st *storeState) error {
					for _, run := range st.Runs {
						if run.Outcome.Status == RunSucceeded && run.Outcome.Snapshot != "" {
							complete = true
						}
					}
					return nil
				}); err != nil {
					return err
				}
				if complete && collected.CompareAndSwap(false, true) {
					_, err := c.Collect(base)
					return err
				}
				return nil
			}}
			view, err := i.Acquire(ctx, AcquireOptions{Freshness: RequireCurrent})
			if view != nil {
				defer view.Close()
			}
			if !collected.Load() {
				t.Fatal("completed-result collection interleaving was not exercised")
			}
			if err != nil {
				t.Fatal("RequireCurrent lost its completed refresh result", err)
			}
			if view.Snapshot().ID == "" {
				t.Fatal("missing acquired result identity")
			}
			if record, err := view.Get(base, "derived"); err != nil || record.Value.Text != "result" {
				t.Fatal("acquired record unavailable", record, err)
			}
		})
	}
}

func TestRequireCurrentPinsSharedSupersededResult(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		t.Run(string(mode), func(t *testing.T) {
			base, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			entered := make(chan SnapshotID, 1)
			var blocked atomic.Bool
			var store *Store
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				policy.History.RunDetailsTTL = time.Nanosecond
				spec.Retention = &policy
				spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://shared-result", URI: "test://shared-result", Content: []byte("result")}})}
				spec.Contract = runResultGateContract{spec.Contract, func() {
					if store == nil || blocked.Load() {
						return
					}
					var result SnapshotID
					if err := store.read(base, func(st *storeState) error {
						for _, run := range st.Runs {
							if run.Outcome.Status == RunRunning && run.Outcome.Snapshot != "" {
								result = run.Outcome.Snapshot
							}
						}
						return nil
					}); err != nil || result == "" || !blocked.CompareAndSwap(false, true) {
						return
					}
					entered <- result
					select {
					case <-release:
					case <-base.Done():
					}
				}}
			})
			store = c.options.Store
			run, err := i.Refresh(base, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			var result SnapshotID
			select {
			case result = <-entered:
			case <-base.Done():
				t.Fatal(base.Err())
			}
			var collected atomic.Bool
			ctx := runResultCollectionContext{base, func() error {
				if collected.Load() {
					return nil
				}
				complete := false
				if err := store.read(base, func(st *storeState) error {
					live := st.Runs[run.ID()]
					complete = live != nil && live.Outcome.Status == RunSucceeded
					return nil
				}); err != nil {
					return err
				}
				if complete && collected.CompareAndSwap(false, true) {
					_, err := c.Collect(base)
					return err
				}
				return nil
			}}
			type acquired struct {
				view *ReadView[testValue]
				err  error
			}
			done := make(chan acquired, 1)
			joined := make(chan struct{})
			defer func() {
				unblock()
				cancel()
				select {
				case <-joined:
				case <-time.After(time.Second):
					t.Error("acquire caller did not stop after release")
				}
			}()
			go func() {
				defer close(joined)
				view, err := i.Acquire(ctx, AcquireOptions{Freshness: RequireCurrent})
				done <- acquired{view, err}
			}()
			// Wait for the second caller's durable interest in this exact shared run.
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for bound := false; !bound; {
				if err := store.read(base, func(st *storeState) error {
					for _, pin := range st.Pins {
						bound = bound || pin.Run == run.ID()
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if !bound {
					select {
					case <-ticker.C:
					case <-base.Done():
						t.Fatal("shared acquisition did not bind", base.Err())
					}
				}
			}
			host := publish(t, i, "supersede-result", put("host", "newer", 0))
			waitWorkerIdle(t, c, "proposal:"+string(host.Submission.ID))
			if _, err := c.Collect(base); err != nil {
				t.Fatal(err)
			}
			unblock()
			var out acquired
			select {
			case out = <-done:
			case <-base.Done():
				t.Fatal(base.Err())
			}
			if out.view != nil {
				defer out.view.Close()
			}
			if out.err != nil || out.view == nil || out.view.Snapshot().ID != result || result == host.PublishedSnapshot || !collected.Load() {
				t.Fatal("exact shared result handoff failed", out.err, result, host.PublishedSnapshot, collected.Load())
			}
			if _, err := out.view.Get(base, "host"); !errors.Is(err, ErrNotFound) {
				t.Fatal("acquisition advanced beyond its actual run result", err)
			}
			if err := store.read(base, func(st *storeState) error {
				if len(st.Runs) != 1 {
					t.Error("identical acquisition did not share the run")
				}
				for _, pin := range st.Pins {
					if pin.Run != "" {
						t.Error("temporary acquisition pin survived the handoff")
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := out.view.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Collect(base); err != nil {
				t.Fatal(err)
			}
			if remaining, err := i.OpenSnapshot(base, result); !errors.Is(err, ErrNotFound) {
				if remaining != nil {
					_ = remaining.Close()
				}
				t.Fatal("released superseded result remained protected", err)
			}
		})
	}
}
