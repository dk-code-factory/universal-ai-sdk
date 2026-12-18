package agents_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

var _ func(*agents.Collaboration, context.Context, agents.CheckpointCaptureOptions) (*agents.Checkpoint, error) = (*agents.Collaboration).CaptureCheckpointWithOptions

type runtimeStoreBackend struct {
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (b *runtimeStoreBackend) Run(ctx context.Context, _ agents.Request, _ func(agents.Event)) (agents.Response, error) {
	b.calls.Add(1)
	close(b.entered)
	select {
	case <-b.release:
	case <-ctx.Done():
		return agents.Response{}, ctx.Err()
	}
	return agents.Response{Text: "terminal result", Accounting: &agents.NativeAccounting{Provider: agents.Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":10,"output_tokens":2}`)}}, nil
}

func runtimeStoreReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("output channel closed before its expected value")
		}
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("runtime/store operation timed out")
		var zero T
		return zero
	}
}

func runtimeStoreDone(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("completion channel sent a value instead of closing")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("completion channel did not close")
	}
}

func runtimeStoreCapture(t *testing.T, h *agents.Collaboration, options agents.CheckpointCaptureOptions) *agents.Checkpoint {
	t.Helper()
	c, err := h.CaptureCheckpointWithOptions(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	read, err := agents.ReadCheckpoint(bytes.NewReader(c.Bytes()), agents.CheckpointReadLimits{})
	if err != nil || read.ArtifactDigest() != c.ArtifactDigest() {
		t.Fatal("public capture readback", err)
	}
	return c
}

func TestCheckpointRuntimeStoreConstructionAndPostDone(t *testing.T) {
	t.Parallel()
	for _, agentFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "collaboration-first", true: "agent-first"}[agentFirst], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			input := make(chan agents.Work, 1)
			options := agents.CheckpointCollaborationOptions{CollaborationOptions: agents.CollaborationOptions{Work: input}, Journal: &agents.CheckpointJournalOptions{}}
			var callbacks atomic.Int32
			op := agents.CollaborationOperation{Name: "probe", Description: "Count unexpected execution", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
				callbacks.Add(1)
				return nil, nil
			}}
			var h *agents.Collaboration
			var bridge *agents.CollaborationBridge
			var tools []agents.Tool
			var err error
			if agentFirst {
				bridge, err = agents.NewCollaborationBridge(op)
				if err == nil {
					tools = []agents.Tool{bridge.Tool()}
				}
			} else {
				h, err = agents.NewCheckpointCollaboration(ctx, options)
				if err == nil {
					t.Cleanup(func() { _ = h.Close() })
					tools, err = h.Tools("worker", op)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			backend := &runtimeStoreBackend{entered: make(chan struct{}), release: make(chan struct{})}
			var release sync.Once
			t.Cleanup(func() { release.Do(func() { close(backend.release) }) })
			team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"native": {Provider: agents.Codex, Tools: tools}}, Prices: agents.PriceBook{agents.Codex: {"test": {Input: 1, Output: 1, Label: "test"}}}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = team.Close() })
			a, err := team.Start(ctx, "native")
			if err != nil {
				t.Fatal(err)
			}
			if agentFirst {
				h, err = agents.NewCheckpointCollaboration(ctx, options)
				if err == nil {
					t.Cleanup(func() { _ = h.Close() })
					err = bridge.Bind(h, "worker", a)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = h.Attach("worker", a); err != nil {
				t.Fatal(err)
			}
			input <- agents.Work{ID: "one-native-turn", Assignee: "worker", Goal: "one accounting owner"}
			if admission := runtimeStoreReceive(t, h.Admissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			runtimeStoreDone(t, backend.entered)
			a0 := runtimeStoreCapture(t, h, agents.CheckpointCaptureOptions{StoreID: "destination-a"})
			b0 := runtimeStoreCapture(t, h, agents.CheckpointCaptureOptions{StoreID: "destination-b"})
			release.Do(func() { close(backend.release) })
			if outcome := runtimeStoreReceive(t, h.Outcomes()); outcome.Outcome.Err != nil || outcome.WorkID != "one-native-turn" || outcome.Outcome.Result.TaskID == "" || outcome.Outcome.Result.AgentID != a.Status().AgentID {
				t.Fatal(outcome)
			}
			close(input)
			runtimeStoreDone(t, h.Done())
			a1 := runtimeStoreCapture(t, h, agents.CheckpointCaptureOptions{Parent: a0})
			b1 := runtimeStoreCapture(t, h, agents.CheckpointCaptureOptions{Parent: b0})
			sibling := runtimeStoreCapture(t, h, agents.CheckpointCaptureOptions{Parent: a0})
			if a1.Header().Generation != 2 || b1.Header().Generation != 2 || a1.Header().StoreID == b1.Header().StoreID || a1.Header().ParentArtifactDigest != a0.ArtifactDigest() || b1.Header().ParentArtifactDigest != b0.ArtifactDigest() {
				t.Fatal("independent lineage lost")
			}
			closeRuntime := func() {
				t.Helper()
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
				if a.Status().Closed {
					t.Fatal("collaboration closed borrowed agent")
				}
				if err := team.Close(); err != nil {
					t.Fatal(err)
				}
				if backend.calls.Load() != 1 || callbacks.Load() != 0 || len(team.Ledger().Entries()) != 1 {
					t.Fatal("original execution/accounting changed")
				}
			}
			if runtime.GOOS != "linux" {
				closeRuntime()
				if _, err := agents.OpenCheckpointStore("unused", agents.CheckpointStoreOptions{}); !errors.Is(err, agents.ErrCheckpointUnsupported) {
					t.Fatal("unsupported platform hidden", err)
				}
				return
			}
			dir := t.TempDir()
			if err := os.Chmod(dir, 0700); err != nil {
				t.Fatal(err)
			}
			open := func(path string) *agents.CheckpointStore {
				t.Helper()
				s, err := agents.OpenCheckpointStore(path, agents.CheckpointStoreOptions{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return s
			}
			pathA, pathB := filepath.Join(dir, "a.json"), filepath.Join(dir, "b.json")
			sa, sb := open(pathA), open(pathB)
			closeRuntime()
			parallelCommit := func(ca, cb *agents.Checkpoint) {
				t.Helper()
				done := make(chan error, 2)
				for _, pair := range []struct {
					s *agents.CheckpointStore
					c *agents.Checkpoint
				}{{sa, ca}, {sb, cb}} {
					go func(s *agents.CheckpointStore, c *agents.Checkpoint) {
						r, e := s.Commit(context.Background(), c)
						if e == nil && (!r.Confirmed() || r.ArtifactDigest() != c.ArtifactDigest() || !reflect.DeepEqual(r.Header(), c.Header())) {
							e = errors.New("receipt changed candidate identity")
						}
						done <- e
					}(pair.s, pair.c)
				}
				for range 2 {
					if err := runtimeStoreReceive(t, done); err != nil {
						t.Fatal(err)
					}
				}
			}
			parallelCommit(a0, b0)
			parallelCommit(a1, b1)
			for _, wrong := range []*agents.Checkpoint{sibling, b1} {
				if _, err := sa.Commit(context.Background(), wrong); !errors.Is(err, agents.ErrCheckpointConflict) {
					t.Fatal("CAS accepted stale sibling or foreign store", err)
				}
			}
			contenders := make(chan error, 2)
			for range 2 {
				go func() {
					other, err := agents.OpenCheckpointStore(pathA, agents.CheckpointStoreOptions{})
					if other != nil {
						_ = other.Close()
					}
					contenders <- err
				}()
			}
			for range 2 {
				if err := runtimeStoreReceive(t, contenders); !errors.Is(err, agents.ErrCheckpointBusy) {
					t.Fatal("concurrent writer admitted", err)
				}
			}
			if err := sa.Close(); err != nil {
				t.Fatal(err)
			}
			sa = open(pathA)
			state, err := sa.Snapshot(context.Background())
			if err != nil || state.Confirmed != nil || state.Pending.ArtifactDigest() != a1.ArtifactDigest() {
				t.Fatal("lost receipt identity", state, err)
			}
			for range 3 {
				r, err := sa.Confirm(context.Background(), a1.ArtifactDigest())
				if err != nil || !r.Confirmed() || !reflect.DeepEqual(r.Header(), a1.Header()) {
					t.Fatal("post-Done confirmation", r, err)
				}
				read, err := agents.ReadCheckpoint(bytes.NewReader(state.Pending.Bytes()), agents.CheckpointReadLimits{})
				if err != nil || read.ArtifactDigest() != a1.ArtifactDigest() {
					t.Fatal("post-Done read", err)
				}
			}
			if backend.calls.Load() != 1 || callbacks.Load() != 0 || len(team.Ledger().Entries()) != 1 {
				t.Fatal("store operations repeated execution/accounting")
			}
			info, err := os.Stat(pathA)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatal("artifact ownership", info, err)
			}
			for _, kind := range []string{"symlink", "hardlink"} {
				bad := filepath.Join(dir, kind)
				if kind == "symlink" {
					err = os.Symlink(pathA, bad)
				} else {
					err = os.Link(pathA, bad)
				}
				if err != nil {
					t.Fatal(err)
				}
				other, err := agents.OpenCheckpointStore(bad, agents.CheckpointStoreOptions{})
				if other != nil {
					_ = other.Close()
				}
				if !errors.Is(err, agents.ErrCheckpointConflict) || strings.Contains(err.Error(), dir) {
					t.Fatal("unsafe alias accepted or private path exposed", err)
				}
				if err := os.Remove(bad); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := os.ReadFile(pathA)
			if err != nil || !bytes.Equal(raw, a1.Bytes()) {
				t.Fatal("unsafe alias attempt changed caller bytes", err)
			}
		})
	}
}
