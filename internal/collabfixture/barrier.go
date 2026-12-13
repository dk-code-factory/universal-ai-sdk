package collabfixture

import (
	"context"
	"errors"
	"sync"
)

// ErrDeadlineRequired rejects an unbounded fixture wait. A caller may shorten
// its scenario deadline for each wait; this helper creates no clock or worker.
var ErrDeadlineRequired = errors.New("fixture barrier requires a context deadline")

// Barrier observes the first arrival and blocks arrivals until Release or their
// own cancellation. Construct with NewBarrier; a barrier cannot be reset.
type Barrier struct {
	arrived     chan struct{}
	released    chan struct{}
	arrivalOnce sync.Once
	releaseOnce sync.Once
}

func NewBarrier() *Barrier {
	return &Barrier{arrived: make(chan struct{}), released: make(chan struct{})}
}

// Arrive signals the first arrival, then waits for release with a finite bound.
// Already observed cancellation wins over release; later cancellation may race
// with a successful return. A canceled arrival does not release other arrivals.
func (b *Barrier) Arrive(ctx context.Context) error {
	if err := boundedContext(ctx); err != nil {
		return err
	}
	b.arrivalOnce.Do(func() { close(b.arrived) })
	select {
	case <-b.released:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait observes the first arrival. Release alone does not signal an arrival.
func (b *Barrier) Wait(ctx context.Context) error {
	if err := boundedContext(ctx); err != nil {
		return err
	}
	select {
	case <-b.arrived:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release unblocks all current and future arrivals. It is safe to call repeatedly
// or concurrently, including cleanup that first cancels the scenario context.
func (b *Barrier) Release() {
	b.releaseOnce.Do(func() { close(b.released) })
}

func boundedContext(ctx context.Context) error {
	if ctx == nil {
		return ErrDeadlineRequired
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		return ErrDeadlineRequired
	}
	return nil
}
