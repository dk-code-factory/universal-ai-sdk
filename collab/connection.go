package collab

import (
	"context"
	agents "github.com/dkropachev/universal-ai-sdk"
	"time"
)

type ReviewReviseOptions = agents.ReviewReviseOptions

// ConnectionOptions borrows exactly two caller-started participant instances.
// Work supplies both responsibilities through the ordinary assigned-work input.
// Collaboration's Work/Control/AssignedWork.Work/Room/Connection slots are owned
// by this pattern. Missing coordinator/status policy permits construction only.
type ConnectionOptions struct {
	Participants  [2]string
	Work          <-chan Work
	Control       <-chan Control
	ReviewRevise  *ReviewReviseOptions
	Collaboration agents.CollaborationOptions
}
type RunConnectionOptions struct {
	ConnectionOptions
	MaxAdmittedWork int
	MaxElapsed      time.Duration
}

// Connection delegates one common profile-bearing engine. Its live outputs
// have no hidden reader, relay or separate semantic completion algorithm.
type Connection struct{ *Room }

func newConnection(ctx context.Context, o ConnectionOptions, count int, elapsed time.Duration) (*Connection, error) {
	c := o.Collaboration
	if c.Connection != nil || c.Room != nil {
		return nil, agents.ErrConnectionConfiguration
	}
	c.Connection = &agents.CollaborationConnectionOptions{Participants: o.Participants, ReviewRevise: o.ReviewRevise}
	room, err := newRoom(ctx, RoomOptions{Work: o.Work, Control: o.Control, Collaboration: c}, count, elapsed)
	if err != nil {
		return nil, err
	}
	return &Connection{Room: room}, nil
}
func NewConnection(ctx context.Context, o ConnectionOptions) (*Connection, error) {
	return newConnection(ctx, o, 0, 0)
}
func RunConnection(ctx context.Context, o RunConnectionOptions) (*Connection, error) {
	if o.MaxAdmittedWork <= 0 || o.MaxElapsed <= 0 {
		return nil, agents.ErrConnectionConfiguration
	}
	return newConnection(ctx, o.ConnectionOptions, o.MaxAdmittedWork, o.MaxElapsed)
}
func (c *Connection) Tools(alias string, operations ...agents.CollaborationOperation) ([]agents.Tool, error) {
	if len(operations) == 0 {
		operations = agents.ConnectionOperations()
	}
	return c.Core().Tools(alias, operations...)
}
