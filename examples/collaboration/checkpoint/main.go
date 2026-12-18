// Offline checkpoint capture, explicit persistence and inert post-Done readback.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/collabdemo"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

var content = flag.Bool("content", false, "persist approved work-message content")
var directory = flag.String("dir", "", "existing private directory; retain the artifact here")

func main() {
	flag.Parse()
	collabdemo.Main(run)
}

func run(ctx context.Context, own *collabdemo.Owners) (err error) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	own.Release(finish)
	backend, err := collabfixture.NewBackend(1, func(ctx context.Context, _ agents.Request, _ func(agents.Event)) (agents.Response, error) {
		close(entered)
		select {
		case <-release:
			return agents.Response{Text: "offline evidence"}, nil
		case <-ctx.Done():
			return agents.Response{}, ctx.Err()
		}
	})
	if err != nil {
		return err
	}
	input := make(chan agents.Work, 1)
	journal := &agents.CheckpointJournalOptions{}
	choice := "off"
	if *content {
		choice = "work_messages"
		journal.Content.Policy.Categories = []string{"work_messages"}
	}
	h, err := agents.NewCheckpointCollaboration(ctx, agents.CheckpointCollaborationOptions{
		CollaborationOptions: agents.CollaborationOptions{Work: input, MaxWork: 1, MaxPending: 1}, Journal: journal,
	})
	if err != nil {
		return fmt.Errorf("create collaboration: %w", err)
	}
	own.Pattern(h)
	tools, err := h.Tools("worker", agents.CollaborationParticipantOperation())
	if err != nil {
		return err
	}
	team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex, Tools: tools}}})
	if err != nil {
		return err
	}
	own.Team(team)
	a, err := team.Start(ctx, "worker")
	if err != nil {
		return err
	}
	own.Agent(a)
	if err = h.Attach("worker", a); err != nil {
		return err
	}
	input <- agents.Work{ID: "example", Assignee: "worker", Goal: "approved example goal"}
	admitted := next(ctx, h.Admissions())
	require(admitted.Admitted && admitted.WorkID == "example", "in-memory admission")
	done(ctx, entered)
	first, err := h.CaptureCheckpointWithOptions(ctx, agents.CheckpointCaptureOptions{StoreID: "example-store"})
	if err != nil {
		return fmt.Errorf("capture running: %w", err)
	}
	dir := *directory
	if dir == "" {
		dir, err = os.MkdirTemp("", "sdk-checkpoint-")
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	}
	path := filepath.Join(dir, first.Header().CheckpointID+".json")
	store, err := agents.OpenCheckpointStore(path, agents.CheckpointStoreOptions{})
	if errors.Is(err, agents.ErrCheckpointUnsupported) {
		fmt.Println("checkpoint storage=unsupported")
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	r, err := store.Commit(ctx, first)
	if err != nil {
		return err
	}
	require(r.Confirmed() && r.ArtifactDigest() == first.ArtifactDigest(), "separate durability receipt")
	finish()
	out := next(ctx, h.Outcomes())
	require(out.WorkID == "example" && out.Outcome.Err == nil && out.Outcome.Result.TaskID != "", "original outcome")
	close(input)
	done(ctx, h.Done())
	child, err := h.CaptureCheckpointWithOptions(ctx, agents.CheckpointCaptureOptions{Parent: first})
	if err != nil {
		return fmt.Errorf("capture Done: %w", err)
	}
	r, err = store.Commit(ctx, child)
	if err != nil {
		return err
	}
	require(r.Confirmed() && r.Header().Generation == 2 && r.Header().ParentArtifactDigest == first.ArtifactDigest(), "parent CAS")
	if err = h.Close(); err != nil {
		return err
	}
	require(!a.Status().Closed, "borrowed agent remains caller-owned")
	if err = team.Close(); err != nil {
		return err
	}
	if err = store.Close(); err != nil {
		return err
	}
	// Reopening validates bytes, but does not inherit a previous durability receipt.
	reopened, err := agents.OpenCheckpointStore(path, agents.CheckpointStoreOptions{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reopened.Close()) }()
	s, err := reopened.Snapshot(ctx)
	if err != nil {
		return err
	}
	require(s.Confirmed == nil && s.Pending != nil && s.Pending.ArtifactDigest() == child.ArtifactDigest(), "reopen is pending")
	r, err = reopened.Confirm(ctx, s.Pending.ArtifactDigest())
	if err != nil {
		return err
	}
	require(r.Confirmed() && r.ArtifactDigest() == child.ArtifactDigest(), "explicit exact confirmation")
	if err = reopened.Close(); err != nil {
		return err
	}
	read, err := agents.ReadCheckpoint(bytes.NewReader(child.Bytes()), agents.CheckpointReadLimits{})
	if err != nil {
		return err
	}
	require(read.ArtifactDigest() == child.ArtifactDigest(), "inert post-close read")
	require(len(backend.Calls()) == 1 && len(team.Ledger().Entries()) == 1, "sole execution/accounting owner")
	require(bytes.Contains(read.Payload(), []byte("approved example goal")) == *content, "work-message persistence choice")
	require((*content && len(read.Header().Content.Categories) == 1) || (!*content && len(read.Header().Content.Categories) == 0), "explicit content choice")
	fmt.Printf("checkpoint admission=memory durability=confirmed generation=2 reopened=pending confirm=explicit read=inert content=%s native=1 ledger=1\n", choice)
	if *directory != "" {
		fmt.Printf("checkpoint artifact=%s\n", path)
	}
	return nil
}

func next[T any](ctx context.Context, ch <-chan T) T {
	select {
	case value, ok := <-ch:
		require(ok, "output closed before expected value")
		return value
	case <-ctx.Done():
		panic(ctx.Err())
	}
}
func done(ctx context.Context, ch <-chan struct{}) {
	select {
	case _, ok := <-ch:
		require(!ok, "completion sent a value")
	case <-ctx.Done():
		panic(ctx.Err())
	}
}
func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}
