package agents

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReplacementEnableConcurrentWorkTransaction(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 64; i++ {
		h, err := NewCollaboration(ctx, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		applied := make(chan error, 1)
		go func() {
			<-start
			for j := 0; j < 128; j++ {
				_, err := h.ApplyWorkTransaction(ctx, WorkTransaction{ID: "concurrent"})
				if !errors.Is(err, ErrUnsupportedFeature) && !errors.Is(err, ErrWorkOwnership) {
					applied <- err
					return
				}
			}
			applied <- nil
		}()
		close(start)
		err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return nil, ErrReplacement }, Validate: func(context.Context, ReplacementCandidate) error { return nil }})
		if err != nil {
			_ = collabClose(t, h)
			t.Fatal(err)
		}
		select {
		case err := <-applied:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error("concurrent public transaction did not return", ctx.Err())
		}
		if h.Snapshot().WorkOwnership == nil {
			t.Error("replacement ownership was not published")
		}
		if err := collabClose(t, h); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplacementMoneyCheckpointFailureCompletesReservedSupervisor(t *testing.T) {
	t.Parallel()

	want := errors.New("host rejected financial-domain replacement")
	var owner *replacementMoneyOwner
	err := spendingSupervisorCancelledAfterReservation(t, func(f *supervisorFixture) error {
		bridge := &CollaborationBridge{catalog: f.supervisor.c.collaborationTools.catalog}
		owner = replacementAdoptMoneyDomain(t, f.team, f.supervisor.c.ctx, "supervisor", bridge)
		owner.validationError = want
		return replacementMoneyCheckpointResult(t, f.team)
	})
	if !errors.Is(err, want) {
		t.Fatal("checkpoint failure did not propagate after physical completion", err)
	}
	rows := owner.h.ReplacementSnapshot()
	if len(rows) != 1 || rows[0].Applied || rows[0].State != "rejected" || !errors.Is(rows[0].Err, want) || owner.applied {
		t.Fatal("expected genuine H1 validation rejection", rows)
	}
	if owner.candidate.Status().Closed || len(owner.candidate.Results()) != 0 {
		t.Fatal("rejected borrowed candidate was closed or invoked")
	}
}

func TestReplacementMoneyCoverageUsesRegisteredFamilyAndNestedScenario(t *testing.T) {
	t.Parallel()

	t.Run("renamed-wrapper", func(t *testing.T) {
		t.Parallel()

		replacementMoneyRunFamily(t, func(t *testing.T) {
			t.Run("nested-scenario", func(t *testing.T) {
				t.Parallel()

				options := Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"same": {Provider: Codex}}}
				team, _ := spendingFamilyTeam(t, options)
				replacementMoneyCheckpoint(t, team)
				entry, ok := replacementMoneyOwners.Load(team)
				if !ok || !entry.(*replacementMoneyOwner).applied {
					t.Fatal("renaming or nesting removed the actual H1 checkpoint")
				}
				unregistered, _ := workloadTeam(t, options)
				if err := replacementMoneyCheckpointResult(t, unregistered); !errors.Is(err, errReplacementMoneyOwner) {
					t.Fatal("registered family silently skipped absent owner", err)
				}
			})
		})
	})
}
