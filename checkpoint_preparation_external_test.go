package agents_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

var _ func(context.Context, agents.CheckpointPreparationRequest) (*agents.Collaboration, agents.CheckpointPreparationReceipt, error) = (*agents.CheckpointPreparation)(nil).Prepare

func TestCheckpointPreparationPublicOwnerIsInert(t *testing.T) {
	t.Parallel()
	backend := &inertCheckpointBackend{}
	var callbacks atomic.Int32
	team, err := agents.New(agents.Options{Backend: backend, OnEvent: func(agents.Event) { callbacks.Add(1) }, Agents: map[string]agents.AgentConfig{
		"builder": {Provider: agents.Codex, OnInput: func(context.Context, string) (string, error) { callbacks.Add(1); return "", nil }},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	_, source := publicArtifact(t)
	var preparation agents.CheckpointPreparation
	request := agents.CheckpointPreparationRequest{ID: "host-request", Source: source}
	if core, _, err := preparation.Prepare(context.Background(), request); core != nil || !errors.Is(err, agents.ErrCheckpointUnconfirmed) {
		t.Fatal("read implied durability", err)
	}
	request.AllowUnconfirmed = true
	core, receipt, err := preparation.Prepare(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	closeAttempted := false
	closeCore := func() {
		t.Helper()
		if closeAttempted {
			return
		}
		closeAttempted = true
		finished := make(chan error, 1)
		go func() { finished <- core.Close() }()
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("prepared Close timed out")
		}
	}
	defer closeCore()
	if receipt.Confirmed() || receipt.ID() != request.ID || receipt.Source().ArtifactDigest() != source.ArtifactDigest() || core.ID() == source.Header().CollaborationID {
		t.Fatal("source granted live identity or durability")
	}
	if snapshot := core.Snapshot(); !snapshot.Closed || snapshot.Done || len(snapshot.Work) != 0 || len(snapshot.Participants) != 0 {
		t.Fatal("prepared core acquired state", snapshot)
	}
	_, err = core.Tools("future", agents.CollaborationOperation{Name: "probe", Description: "Count unexpected execution", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
		callbacks.Add(1)
		return nil, nil
	}})
	if err != nil {
		t.Fatal("paused tool preparation", err)
	}
	if calls := backend.calls.Load(); calls != 0 || callbacks.Load() != 0 {
		t.Fatal("preparation ran native/host code", calls, callbacks.Load())
	}
	request.NativeResume = true
	if core, _, err := preparation.Prepare(context.Background(), request); core != nil || !errors.Is(err, agents.ErrUnsupportedFeature) {
		t.Fatal("native resume accepted", err)
	}
	request.NativeResume = false
	if retry, r, err := preparation.Prepare(context.Background(), request); err != nil || retry != core || r.RequestDigest() != receipt.RequestDigest() {
		t.Fatal("exact public retry", err)
	}
	closeCore()
	select {
	case <-core.Done():
	default:
		t.Fatal("paused Close did not finish")
	}
	select {
	case _, ok := <-core.Events():
		if ok {
			t.Fatal("prepared core published events")
		}
	default:
		t.Fatal("prepared event output remains open after Done")
	}
	if _, _, err := preparation.Prepare(context.Background(), request); !errors.Is(err, agents.ErrCheckpointClosed) {
		t.Fatal("closed preparation reused", err)
	}
	if backend.calls.Load() != 0 || callbacks.Load() != 0 {
		t.Fatal("shutdown ran host code")
	}
}
