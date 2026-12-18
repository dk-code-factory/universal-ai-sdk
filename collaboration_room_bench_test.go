package agents

import (
	"context"
	"runtime"
	"testing"
)

func BenchmarkRoomReadySnapshot(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	var h *Collaboration
	var team *Orchestrator
	var owners []*Agent
	b.Cleanup(func() {
		cancel()
		if h != nil {
			_ = h.Close()
		}
		if team != nil {
			_ = team.Close()
		}
		runtime.KeepAlive(owners)
	})
	var err error
	h, err = NewCollaboration(ctx, CollaborationOptions{
		AssignedWork: &AssignedWorkOptions{Work: make(chan AssignedWork), StatusPolicy: acceptWorkPolicy},
		Peers:        &PeerOptions{},
		Coordinator:  &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)},
		Participants: &ParticipantOptions{},
		Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{
			{Participant: "a"}, {Participant: "b"},
		}},
	})
	if err != nil {
		b.Fatal(err)
	}
	bridge, err := NewCollaborationBridge(RoomOperations()...)
	if err != nil {
		b.Fatal(err)
	}
	team, err = New(Options{
		Backend: toolSessionBackend(make(chan collaborationToolSession, 1)),
		Agents:  map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{bridge.Tool()}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	for _, alias := range []string{"a", "b"} {
		a, err := team.Start(ctx, "same")
		if err != nil {
			b.Fatal(err)
		}
		owners = append(owners, a)
		if err := bridge.Bind(h, alias, a); err != nil {
			b.Fatal(err)
		}
		if err := h.Attach(alias, a); err != nil {
			b.Fatal(err)
		}
	}
	if !h.Snapshot().Room.Ready {
		b.Fatal("canonical room is not ready")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !h.Snapshot().Room.Ready {
			b.Fatal("room lost readiness")
		}
	}
	b.StopTimer()
	runtime.KeepAlive(owners)
}
