package collab

import (
	"context"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// PipelineOptions supplies a fixed graph and caller-owned typed input to one
// common room engine. Prepare tools before Start; attach borrowed Agents after
// construction. Collaboration owns policies, clocks, counts and finite limits.
type PipelineOptions struct {
	Graph         *agents.CompiledPipelineGraph
	Work          <-chan agents.PipelineWork
	Control       <-chan Control
	Collaboration agents.CollaborationOptions
}
type RunPipelineOptions struct {
	PipelineOptions
	MaxAdmittedWork int
	MaxElapsed      time.Duration
}

// Pipeline exposes the original common channels and advanced Core APIs. It has
// no input forwarder, output collector, scheduler or separate lifetime owner.
type Pipeline struct{ *Room }

func newPipeline(ctx context.Context, o PipelineOptions, count int, elapsed time.Duration) (*Pipeline, error) {
	c := o.Collaboration
	if c.Pipeline != nil || c.Room != nil || c.Connection != nil || c.Work != nil || c.Control != nil || c.AssignedWork != nil && c.AssignedWork.Work != nil {
		return nil, agents.ErrPipeline
	}
	c.Pipeline = &agents.CollaborationPipelineOptions{Graph: o.Graph, Work: o.Work, MaxAdmittedWork: count, MaxElapsed: elapsed}
	c.Control = o.Control
	core, err := agents.NewCollaboration(ctx, c)
	if err != nil {
		return nil, err
	}
	return &Pipeline{Room: &Room{core: core}}, nil
}
func NewPipeline(ctx context.Context, o PipelineOptions) (*Pipeline, error) {
	return newPipeline(ctx, o, 0, 0)
}
func RunPipeline(ctx context.Context, o RunPipelineOptions) (*Pipeline, error) {
	if o.MaxAdmittedWork <= 0 || o.MaxElapsed <= 0 {
		return nil, agents.ErrPipeline
	}
	return newPipeline(ctx, o.PipelineOptions, o.MaxAdmittedWork, o.MaxElapsed)
}
