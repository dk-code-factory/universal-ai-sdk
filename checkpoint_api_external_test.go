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
	"sync/atomic"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// Compile the new public API alongside original source compatibility contracts.
var _ = agents.Task{"builder", "prompt"}
var _ = map[agents.AgentStatus]bool{{}: true}
var _ agents.Backend = (*inertCheckpointBackend)(nil)
var _ func(context.Context, *agents.Checkpoint) (agents.CheckpointDurabilityReceipt, error) = (*agents.CheckpointStore)(nil).Commit
var _ func(context.Context, string) (agents.CheckpointDurabilityReceipt, error) = (*agents.CheckpointStore)(nil).Confirm

type inertCheckpointBackend struct{ calls atomic.Int32 }

func (b *inertCheckpointBackend) Run(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
	b.calls.Add(1)
	return agents.Response{}, nil
}
func (b *inertCheckpointBackend) Start(context.Context, agents.Request) error {
	b.calls.Add(1)
	return nil
}

func publicArtifact(t *testing.T) ([]byte, *agents.Checkpoint) {
	t.Helper()
	// Canonical content-off whole-history fixture: genesis plus lifecycle.
	data, err := os.ReadFile("testdata/checkpoint-public-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := agents.ReadCheckpoint(bytes.NewReader(data), agents.CheckpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	return data, c
}

func TestCheckpointPublicReadData(t *testing.T) {
	t.Parallel()
	data, c := publicArtifact(t)
	h := c.Header()
	if h.Profile != "collaboration-state-v1" || h.CheckpointID != "checkpoint-a" || h.StoreID != "store-a" || h.Generation != 1 || h.ParentGeneration != 0 || h.Records != 4 || len(c.ArtifactDigest()) != 64 || h.Position.JournalSequence != 2 {
		t.Fatal("original source metadata missing", h)
	}
	var payload struct {
		OriginID string `json:"originId"`
	}
	if err := json.Unmarshal(c.Payload(), &payload); err != nil || payload.OriginID != "origin-a" {
		t.Fatal("public data unavailable", payload, err)
	}
	c.Bytes()[0], c.Payload()[0], data[0] = '!', '!', '!'
	h.RequiredFeatures[0] = "changed"
	if c.Header().RequiredFeatures[0] != "owner_records_v1" || c.Bytes()[0] != '{' || c.Payload()[0] != '{' {
		t.Fatal("caller mutated retained data")
	}
	if _, err := agents.ReadCheckpoint(bytes.NewReader([]byte(`{}`)), agents.CheckpointReadLimits{}); err == nil {
		t.Fatal("generic JSON accepted")
	} else {
		var safe *agents.CheckpointError
		if !errors.As(err, &safe) || safe.Kind() == nil || safe.Operation() == "" {
			t.Fatal("public safe error unavailable")
		}
	}
}

func TestCheckpointPublicStoreOwnershipAndInertness(t *testing.T) {
	t.Parallel()
	backend := &inertCheckpointBackend{}
	var callbacks atomic.Int32
	team, err := agents.New(agents.Options{
		Backend: backend,
		OnEvent: func(agents.Event) { callbacks.Add(1) },
		Agents: map[string]agents.AgentConfig{"builder": {
			Provider: agents.Codex,
			OnInput:  func(context.Context, string) (string, error) { callbacks.Add(1); return "", nil },
			OnApproval: func(context.Context, agents.ApprovalRequest) (agents.ApprovalDecision, error) {
				callbacks.Add(1)
				return agents.Deny, nil
			},
			Tools: []agents.Tool{{Name: "probe", Description: "Count invocations", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) {
				callbacks.Add(1)
				return nil, nil
			}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = team.Close() }()
	data, c := publicArtifact(t)
	if runtime.GOOS != "linux" {
		if _, err := agents.OpenCheckpointStore("unused", agents.CheckpointStoreOptions{}); !errors.Is(err, agents.ErrCheckpointUnsupported) {
			t.Fatal("unsupported platform hidden", err)
		}
		return
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.json")
	open := func() *agents.CheckpointStore {
		t.Helper()
		s, err := agents.OpenCheckpointStore(path, agents.CheckpointStoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open()
	ctx := context.Background()
	if state, err := s.Snapshot(ctx); err != nil || state.Confirmed != nil || state.Pending != nil {
		t.Fatal("nonempty new store", state, err)
	}
	if _, err := s.Commit(ctx, &agents.Checkpoint{}); !errors.Is(err, agents.ErrCheckpointInvalid) {
		t.Fatal("zero candidate accepted", err)
	}
	r, err := s.Commit(ctx, c)
	if err != nil || !r.Confirmed() || r.ArtifactDigest() != c.ArtifactDigest() || !reflect.DeepEqual(r.Header(), c.Header()) {
		t.Fatal("public commit identity", r, err)
	}
	if other, err := agents.OpenCheckpointStore(path, agents.CheckpointStoreOptions{}); !errors.Is(err, agents.ErrCheckpointBusy) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatal("writer lifetime lost", err)
	}
	if err := team.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(ctx); err != nil {
		t.Fatal("orchestrator closed caller-owned store", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	state, err := s.Snapshot(ctx)
	if err != nil || state.Confirmed != nil || state.Pending.ArtifactDigest() != c.ArtifactDigest() || !bytes.Equal(state.Pending.Bytes(), data) {
		t.Fatal("reopen implicitly confirmed or changed identity", state, err)
	}
	if r, err := s.Confirm(ctx, "different-artifact"); !errors.Is(err, agents.ErrCheckpointConflict) || r.Confirmed() || r.ArtifactDigest() != c.ArtifactDigest() {
		t.Fatal("wrong confirmation identity", r, err)
	}
	if r, err := s.Confirm(ctx, state.Pending.ArtifactDigest()); err != nil || !r.Confirmed() || !reflect.DeepEqual(r.Header(), c.Header()) {
		t.Fatal("explicit confirmation changed identity", r, err)
	}
	if callbacks.Load() != 0 || backend.calls.Load() != 0 {
		t.Fatal("checkpoint operation ran runtime code", callbacks.Load(), backend.calls.Load())
	}
}
