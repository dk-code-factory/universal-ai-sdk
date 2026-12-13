// Package collabdemo contains example process cleanup and rendering only.
// Constructors, prepared tools, host decisions and scripted native calls remain
// in each main package.
package collabdemo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type closer interface{ Close() error }

// Owners keeps borrowed Agents strongly reachable until cancellation and every
// cooperative Close has joined. Register each acquired handle immediately.
type Owners struct {
	cancel   context.CancelFunc
	patterns []closer
	teams    []*agents.Orchestrator
	agents   []*agents.Agent
	releases []func()
}

func (o *Owners) Pattern(p closer)            { o.patterns = append(o.patterns, p) }
func (o *Owners) Team(t *agents.Orchestrator) { o.teams = append(o.teams, t) }
func (o *Owners) Agent(a *agents.Agent)       { o.agents = append(o.agents, a) }
func (o *Owners) Release(f func())            { o.releases = append(o.releases, f) }
func (o *Owners) close() error {
	o.cancel()
	for _, release := range o.releases {
		release()
	}
	joined := make(chan error, 1)
	go func() {
		var err error
		for _, p := range o.patterns {
			if e := p.Close(); e != nil && !errors.Is(e, context.Canceled) {
				err = errors.Join(err, e)
			}
		}
		for _, t := range o.teams {
			if e := t.Close(); e != nil && !errors.Is(e, context.Canceled) {
				err = errors.Join(err, e)
			}
		}
		joined <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	defer runtime.KeepAlive(o.agents)
	select {
	case err := <-joined:
		return err
	case <-ctx.Done():
		return fmt.Errorf("example cleanup did not join: %w", ctx.Err())
	}
}

// Main gives each offline recipe an absolute lifetime and ensures cleanup also
// runs on a failed assertion. A failing recipe exits nonzero after cleanup.
func Main(recipe func(context.Context, *Owners) error) {
	err := run(recipe)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(recipe func(context.Context, *Owners) error) (err error) {
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, 20*time.Second)
	o := &Owners{cancel: cancel}
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("example assertion: %v", value)
		}
		err = errors.Join(err, o.close())
	}()
	return recipe(ctx, o)
}

// Ledger renders unknown values as unknown; no zero or child charge is invented.
func Ledger(team *agents.Orchestrator, collaborationID string) {
	s := team.Ledger().SummaryFor(agents.SpendingFilter{RunID: team.RunID(), Correlation: agents.Correlation{CollaborationID: collaborationID}})
	reported := "unknown"
	if s.ReportedUSD != nil {
		reported = fmt.Sprintf("%.3f", *s.ReportedUSD)
	}
	fmt.Printf("ledger tasks=%d reported_usd=%s (offline synthetic amounts when supplied)\n", s.Tasks, reported)
}
