// Package collab provides persistent and bounded collaboration patterns over the
// shared agents engine. Callers retain ownership of their Agents and inputs.
package collab

import (
	"context"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type Work = agents.AssignedWork
type Assignment = agents.WorkAssignment
type Control = agents.CollaborationControl
type Admission = agents.AssignedWorkAdmission
type Outcome = agents.AssignedWorkOutcome
type Snapshot = agents.CollaborationSnapshot
type ParticipantRequirement = agents.RoomParticipantRequirement

// RoomOptions supplies the caller-owned inputs exactly once. Collaboration
// configures common coordinator, host StatusPolicy, visibility, delivery,
// liveness, ownership and finite limits. Its Work/Control/AssignedWork.Work and
// Room fields must be nil; these slots are owned by this pattern. Missing
// immutable coordinator/status policy leaves the Room constructible but unready.
type RoomOptions struct {
	Work          <-chan Work
	Control       <-chan Control
	Required      []ParticipantRequirement
	Groups        []agents.PeerGroup
	Collaboration agents.CollaborationOptions
}

// RunRoomOptions narrows a room with two mandatory positive finite bounds.
// MaxAdmittedWork counts committed admissions, not submissions/rejections. Its
// cap seals intake and drains; MaxElapsed cancels unfinished work, including
// semantic work awaiting host policy after a native answer or count seal.
type RunRoomOptions struct {
	RoomOptions
	MaxAdmittedWork int
	MaxElapsed      time.Duration
}

// Room delegates one profile-bearing core. Its outputs are the original live
// core channels, with no collector. Core exposes common advanced APIs while its
// immutable room profile continues to enforce readiness and host status.
type Room struct{ core *agents.Collaboration }

func newRoom(ctx context.Context, o RoomOptions, count int, elapsed time.Duration) (*Room, error) {
	c := o.Collaboration
	if c.Work != nil || c.Control != nil || c.Room != nil || c.AssignedWork != nil && c.AssignedWork.Work != nil {
		return nil, agents.ErrRoomConfiguration
	}
	a := agents.AssignedWorkOptions{}
	if c.AssignedWork != nil {
		a = *c.AssignedWork
	}
	a.Work = o.Work
	c.AssignedWork = &a
	c.Control = o.Control
	c.Room = &agents.CollaborationRoomOptions{Required: o.Required, Groups: o.Groups, MaxAdmittedWork: count, MaxElapsed: elapsed}
	h, err := agents.NewCollaboration(ctx, c)
	if err != nil {
		return nil, err
	}
	return &Room{core: h}, nil
}

// NewRoom returns immediately. Persistent means successive finite retained work,
// not unbounded history; MaxWork remains authoritative. Closing Work seals intake
// and drains accepted work. Nil Work is idle until Stop, Close or cancellation.
func NewRoom(ctx context.Context, o RoomOptions) (*Room, error) { return newRoom(ctx, o, 0, 0) }

// RunRoom returns the same live Room immediately. Callers may drain outputs while
// it runs and wait on Done or copied Snapshot. Extra buffered inputs beyond the
// accepted cap remain unread and caller-owned. The SDK never closes inputs.
func RunRoom(ctx context.Context, o RunRoomOptions) (*Room, error) {
	if o.MaxAdmittedWork <= 0 || o.MaxElapsed <= 0 {
		return nil, agents.ErrRoomConfiguration
	}
	return newRoom(ctx, o.RoomOptions, o.MaxAdmittedWork, o.MaxElapsed)
}
func (r *Room) Core() *agents.Collaboration                { return r.core }
func (r *Room) ID() string                                 { return r.core.ID() }
func (r *Room) Attach(alias string, a *agents.Agent) error { return r.core.Attach(alias, a) }
func (r *Room) Detach(alias string) error                  { return r.core.Detach(alias) }
func (r *Room) Tools(alias string, operations ...agents.CollaborationOperation) ([]agents.Tool, error) {
	if len(operations) == 0 {
		operations = agents.RoomOperations()
	}
	return r.core.Tools(alias, operations...)
}

// Bind only delegates binding of an already installed bridge; Attach is separate.
func (r *Room) Bind(b *agents.CollaborationBridge, alias string, a *agents.Agent) error {
	return b.Bind(r.core, alias, a)
}
func (r *Room) Admissions() <-chan Admission { return r.core.AssignedAdmissions() }
func (r *Room) Outcomes() <-chan Outcome     { return r.core.AssignedOutcomes() }
func (r *Room) Events() <-chan agents.Event  { return r.core.Events() }
func (r *Room) Done() <-chan struct{}        { return r.core.Done() }
func (r *Room) Err() error                   { return r.core.Err() }
func (r *Room) Snapshot() Snapshot           { return r.core.Snapshot() }
func (r *Room) Stop() error                  { return r.core.Stop() }
func (r *Room) Close() error                 { return r.core.Close() }
func (r *Room) CoordinatorRequests() <-chan agents.CoordinatorRequest {
	return r.core.CoordinatorRequests()
}
func (r *Room) CoordinatorResults() <-chan agents.CoordinatorResult {
	return r.core.CoordinatorResults()
}
func (r *Room) WorkStatusResults() <-chan agents.WorkStatusResult { return r.core.WorkStatusResults() }
func (r *Room) PeerReceipts() <-chan agents.PeerReceipt           { return r.core.PeerReceipts() }
func (r *Room) SupervisorResults() <-chan agents.SupervisorResult { return r.core.SupervisorResults() }
func (r *Room) WorkPingReceipts() <-chan agents.WorkPingReceipt   { return r.core.WorkPingReceipts() }
func (r *Room) WorkEscalations() <-chan agents.WorkEscalation     { return r.core.WorkEscalations() }
