package agents_test

import (
	"context"
	"errors"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

var _ func(*agents.Collaboration, context.Context) (*agents.Checkpoint, error) = (*agents.Collaboration).CaptureCheckpoint

func TestCheckpointRuntimePublicOptInGuard(t *testing.T) {
	options := agents.CheckpointCollaborationOptions{Journal: &agents.CheckpointJournalOptions{
		Content:    agents.CheckpointJournalContent{Policy: agents.CheckpointContentPolicy{Categories: []string{"reports"}}, Reports: agents.CheckpointContentBounds{MaxBytes: 4096}},
		MaxEntries: 32, MaxReservations: 16,
	}}
	h, err := agents.NewCheckpointCollaboration(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		done := make(chan error, 1)
		go func() { done <- h.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("collaboration close timed out")
		}
	})
	c, err := h.CaptureCheckpoint(context.Background())
	if c != nil || !errors.Is(err, agents.ErrCheckpointUnsupported) {
		t.Fatal("incomplete public capture", c, err)
	}
}
