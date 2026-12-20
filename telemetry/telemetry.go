// Package telemetry provides optional, lossy diagnostic export. It does not
// consume SDK channels or participate in execution, accounting or audit policy.
package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// Record is a bounded projection, never a raw SDK or provider payload. Labels
// are caller-controlled metadata and may be truncated. Text is empty by default.
type Record struct {
	Type, AgentID, TaskID, Agent, Provider string
	CollaborationID, WorkID, Participant   string
	SourceAgentID, RootAgentID             string
	Depth                                  uint64
	Text                                   string
}

// Options defines adapter ownership and bounds. The caller owns the exporter
// and must call Shutdown after producers stop. Export runs serially on one
// worker; it should honor its context and must not call Shutdown synchronously.
type Options struct {
	Capacity        int // Required positive number of queued records, plus one in flight.
	Export          func(context.Context, Record) error
	IncludeContent  bool          // Opt in to Text from SDK output.delta/output.message only.
	MaxFieldBytes   int           // Per metadata field; zero selects 256.
	MaxContentBytes int           // Maximum input JSON bytes for content projection; zero selects 4096.
	ShutdownTimeout time.Duration // Limit on waiting for the worker; zero selects one second.
}

// Stats is a concurrent snapshot. ExportErrors includes exporter panics; errors
// and panic values are never retained. Drops describe only this diagnostic copy.
type Stats struct {
	Enqueued, Exported, ExportErrors                uint64
	DroppedOverflow, DroppedClosed, DroppedShutdown uint64
	Pending                                         int
}

// Adapter owns a bounded queue and exactly one worker. It has no core-channel
// reader. Construct it with New; the zero value is not usable.
type Adapter struct {
	mu      sync.Mutex
	options Options
	queue   chan Record
	wake    chan struct{}
	done    chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
	closed  bool
	stats   Stats
}

func New(options Options) (*Adapter, error) {
	if options.Capacity <= 0 || options.Export == nil || options.MaxFieldBytes < 0 || options.MaxContentBytes < 0 || options.ShutdownTimeout < 0 {
		return nil, errors.New("telemetry requires positive capacity, exporter and nonnegative limits")
	}
	if options.MaxFieldBytes == 0 {
		options.MaxFieldBytes = 256
	}
	if options.MaxContentBytes == 0 {
		options.MaxContentBytes = 4096
	}
	if options.ShutdownTimeout == 0 {
		options.ShutdownTimeout = time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := &Adapter{options: options, queue: make(chan Record, options.Capacity), wake: make(chan struct{}, 1), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	go a.run()
	return a, nil
}

// OnEvent can be installed explicitly in agents.Options.OnEvent. It is safe for
// concurrent callers and never waits for the exporter. A full queue drops the
// newest record. This changes no existing SDK callback or channel semantics.
func (a *Adapter) OnEvent(event agents.Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		a.stats.DroppedClosed++
		return
	}
	if len(a.queue) == cap(a.queue) {
		a.stats.DroppedOverflow++
		return
	}
	a.queue <- a.project(event)
	a.stats.Enqueued++
	a.signal()
}

func (a *Adapter) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func bounded(s string, limit int) string {
	if len(s) > limit {
		s = s[:limit]
		if !utf8.ValidString(s) {
			// Find the first invalid encoding with one forward scan.
			for offset := 0; offset < len(s); {
				r, size := utf8.DecodeRuneInString(s[offset:])
				if r == utf8.RuneError && size == 1 {
					s = s[:offset]
					break
				}
				offset += size
			}
		}
	}
	return strings.Clone(s)
}

func (a *Adapter) project(e agents.Event) Record {
	field := func(s string) string { return bounded(s, a.options.MaxFieldBytes) }
	r := Record{Type: field(e.Type), AgentID: field(e.AgentID), TaskID: field(e.TaskID), Agent: field(e.Agent), Provider: field(string(e.Provider)), CollaborationID: field(e.CollaborationID), WorkID: field(e.WorkID), Participant: field(e.Participant), SourceAgentID: field(e.SourceAgentID), RootAgentID: field(e.RootAgentID), Depth: e.Depth}
	// No generic Data forwarding, even with content enabled. Unknown event types
	// and extra JSON fields (arguments, credentials, native frames) are ignored.
	if a.options.IncludeContent && (e.Type == agents.EventOutputDelta || e.Type == agents.EventOutputMessage) && len(e.Data) <= a.options.MaxContentBytes {
		var output struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(e.Data, &output) == nil {
			r.Text = output.Text
		}
	}
	return r
}

func (a *Adapter) run() {
	defer close(a.done)
	defer a.cancel()
	for {
		a.mu.Lock()
		// Never hold a queue reference across export: expiry can detach the
		// whole pending queue while an uncooperative callback is still active.
		var record Record
		select {
		case record = <-a.queue:
		default:
			closed := a.closed
			a.mu.Unlock()
			if closed {
				return
			}
			<-a.wake
			continue
		}
		a.mu.Unlock()
		err := export(a.ctx, a.options.Export, record)
		a.mu.Lock()
		if err != nil {
			a.stats.ExportErrors++
		} else {
			a.stats.Exported++
		}
		a.mu.Unlock()
	}
}

func export(ctx context.Context, fn func(context.Context, Record) error, record Record) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("telemetry exporter panicked")
		}
	}()
	return fn(ctx, record)
}

func (a *Adapter) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.stats
	s.Pending = len(a.queue)
	return s
}

// Shutdown stops admission and waits for queued diagnostics to drain until ctx
// ends or ShutdownTimeout expires. On expiry it cancels the exporter context,
// detaches pending records and returns ctx.Err or context.DeadlineExceeded.
// Calls are concurrent-safe and idempotently stop admission. Go cannot kill an
// exporter that ignores cancellation: at most one callback/worker can remain
// alive holding one Record and exporter resources. Expiry cleanup does not walk
// the backlog or wait for that callback. Return timing still depends on runtime
// scheduling and mutex acquisition; this is not a real-time guarantee.
func (a *Adapter) Shutdown(ctx context.Context) error {
	timer := time.NewTimer(a.options.ShutdownTimeout)
	defer timer.Stop()
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		a.signal()
	}
	a.mu.Unlock()
	select {
	case <-a.done:
		return nil
	case <-ctx.Done():
		a.abort()
		return ctx.Err()
	case <-timer.C:
		a.abort()
		return context.DeadlineExceeded
	}
}

func (a *Adapter) abort() {
	a.mu.Lock()
	a.stats.DroppedShutdown += uint64(len(a.queue))
	a.queue = nil
	a.mu.Unlock()
	a.cancel()
}
