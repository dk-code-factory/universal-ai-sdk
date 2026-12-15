package agents

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Hold the actual observation-publication boundary after the router records a
// failure. A turn collector must already see that exact failure when it wakes;
// observer scheduling cannot determine its protocol/terminal error category.
type failurePublicationContext struct {
	context.Context
	entered, release chan struct{}
	once             sync.Once
}

func (c *failurePublicationContext) Err() error {
	c.once.Do(func() { close(c.entered) })
	select {
	case <-c.release:
	case <-c.Context.Done():
	}
	return c.Context.Err()
}

func TestNativeClaudeProtocolFailurePrecedesObserverPublication(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"missing-session", "foreign-session"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			b := fixtureRuntime(t, Claude)
			req := Request{AgentID: "publication-instance", TaskID: "publication-task", Agent: AgentConfig{Provider: Claude, Model: "test"}, Prompt: "claude-result-" + mode}
			publication := &failurePublicationContext{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
			var release sync.Once
			var runDone chan struct{}
			t.Cleanup(func() {
				release.Do(func() { close(publication.release) })
				cancel()
				cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				if err := b.CloseAgent(cleanup, req.AgentID); err != nil {
					t.Error(err)
				}
				if runDone != nil {
					select {
					case <-runDone:
					case <-cleanup.Done():
						t.Error("native run did not join", cleanup.Err())
					}
				}
			})
			if err := b.Start(ctx, req); err != nil {
				t.Fatal(err)
			}
			b.mu.Lock()
			n := b.agents[req.AgentID]
			b.mu.Unlock()
			n.router.mu.Lock()
			n.router.observer = &nativeObserver{ctx: publication, queue: make(chan NativeChildEvent, 1)}
			n.router.mu.Unlock()
			answer := make(chan error, 1)
			runDone = make(chan struct{})
			go func() {
				defer close(runDone)
				response, err := b.Run(ctx, req, nil)
				if response.Text != "" || response.Accounting != nil {
					answer <- fmt.Errorf("invalid main result created terminal output/accounting: %+v", response)
					return
				}
				answer <- err
			}()
			select {
			case <-publication.entered:
			case <-ctx.Done():
				t.Fatal("observation publication was not reached", ctx.Err())
			}
			select {
			case err := <-answer:
				if !errors.Is(err, ErrProtocolFailure) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					t.Fatal("observer publication overtook authoritative protocol failure", err)
				}
			case <-ctx.Done():
				t.Fatal("protocol failure waited for observer publication", ctx.Err())
			}
			if !errors.Is(n.conn.failure(), ErrProtocolFailure) || n.conn.ctx.Err() == nil {
				t.Fatal("connection did not retain protocol failure", n.conn.failure())
			}
			release.Do(func() { close(publication.release) })
			select {
			case <-n.router.done:
			case <-ctx.Done():
				t.Fatal("native router did not join", ctx.Err())
			}
		})
	}
}
