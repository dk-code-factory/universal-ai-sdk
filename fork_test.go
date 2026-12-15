package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type forkTestBackend struct {
	mu         sync.Mutex
	starts     map[string]Request
	closes     map[string]int
	forks      []NativeForkRequest
	counts     map[string]int
	capability Capability
	provider   Provider
	capErr     error
	onFork     func(context.Context, NativeForkRequest) (NativeForkResult, error)
	onCaps     func()
	run        func(context.Context, Request) (Response, error)
}

func newForkTestBackend() *forkTestBackend {
	return &forkTestBackend{starts: map[string]Request{}, closes: map[string]int{}, counts: map[string]int{}, provider: Codex, capability: Capability{Feature: FeatureFork, Support: SupportSupported, Availability: AvailabilityAvailable, Evidence: "pinned test history fork contract"}}
}
func (b *forkTestBackend) Start(_ context.Context, r Request) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.starts[r.AgentID] = r
	return nil
}
func (b *forkTestBackend) CloseAgent(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closes[id]++
	delete(b.starts, id)
	return nil
}
func (b *forkTestBackend) Capabilities(_ string) (CapabilitySnapshot, error) {
	if b.onCaps != nil {
		b.onCaps()
	}
	return CapabilitySnapshot{Provider: b.provider, Version: "fixture-1", Features: []Capability{b.capability}, State: "initialized"}, b.capErr
}
func (b *forkTestBackend) ForkAgent(ctx context.Context, r NativeForkRequest) (NativeForkResult, error) {
	b.mu.Lock()
	b.forks = append(b.forks, r)
	b.starts[r.AgentID] = Request{AgentID: r.AgentID, Agent: r.Agent}
	b.mu.Unlock()
	if b.onFork != nil {
		return b.onFork(ctx, r)
	}
	return NativeForkResult{State: ForkCreated, Guarantee: NativeHistory}, nil
}
func (b *forkTestBackend) Run(ctx context.Context, r Request, _ func(Event)) (Response, error) {
	if b.run != nil {
		return b.run(ctx, r)
	}
	b.mu.Lock()
	b.counts[r.AgentID]++
	count := b.counts[r.AgentID]
	b.mu.Unlock()
	usage := json.RawMessage(`{"input_tokens":100,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":10}`)
	if count > 1 {
		usage = json.RawMessage(`{"input_tokens":120,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":14}`)
	}
	return Response{Text: r.AgentID, Accounting: &NativeAccounting{Provider: Codex, Model: "test", Usage: usage, Cumulative: true, ReportedUSD: USD(float64(count))}}, ctx.Err()
}
func forkTestTeam(t *testing.T, b Backend, onEvent func(Event)) (*Orchestrator, *Agent, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	o, e := New(Options{Backend: b, Concurrency: 1, Prices: testPrices(), OnEvent: onEvent, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{collaborationTestTool(t)}}}})
	if e != nil {
		cancel()
		t.Fatal(e)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan error, 1)
		go func() { done <- o.Close() }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("fork cleanup timed out")
		}
	})
	a, e := o.Start(ctx, "same")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { runtime.KeepAlive(a) })
	return o, a, ctx
}
func allowFork(a *Agent) NativeForkOptions {
	return NativeForkOptions{SourceAgentID: a.Status().AgentID, Authorize: func(context.Context, NativeForkAuthorization) (bool, error) { return true, nil }}
}
func forkTurn(t *testing.T, ctx context.Context, a *Agent) Result {
	t.Helper()
	defer runtime.KeepAlive(a)
	h, e := a.MessageWithOptions(ctx, "work", MessageOptions{Correlation: Correlation{CollaborationID: "room", WorkID: newID(), Participant: "same"}})
	if e != nil {
		t.Fatal(e)
	}
	r, e := h.Wait(ctx)
	if e != nil {
		t.Fatal(e)
	}
	return r
}

func TestNativeForkIdentityLineageAccounting(t *testing.T) {
	t.Parallel()

	b := newForkTestBackend()
	var mu sync.Mutex
	var events []Event
	o, source, ctx := forkTestTeam(t, b, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
	first := forkTurn(t, ctx, source)
	child, receipt, e := o.Fork(ctx, source, allowFork(source))
	if e != nil {
		t.Fatal(e)
	}
	defer runtime.KeepAlive(child)
	if receipt.State != ForkCreated || receipt.Guarantee != NativeHistory || receipt.AgentID == source.Status().AgentID || child.Status().AgentID != receipt.AgentID {
		t.Fatalf("receipt: %+v", receipt)
	}
	lineage := ForkLineage{SourceAgentID: source.Status().AgentID, RootAgentID: source.Status().AgentID, Depth: 1}
	if child.DetailedStatus().ForkLineage != lineage || source.DetailedStatus().ForkLineage != (ForkLineage{}) {
		t.Fatal("lineage")
	}
	// The immutable configured template produces a new collaboration binding.
	if child.c.config.Tools[0].CollaborationBinding == source.c.config.Tools[0].CollaborationBinding || child.c.config.Tools[0].CollaborationBinding.controller != child.c {
		t.Fatal("source tool authorization copied")
	}
	result := forkTurn(t, ctx, child)
	if result.ForkLineage != lineage || result.Cost.ForkLineage != lineage || result.AgentID == first.AgentID || result.Cost.EstimatedUSD != nil || result.Cost.ReportedUSD != nil {
		t.Fatalf("first inherited cost: %+v", result)
	}
	if !strings.Contains(strings.Join(result.Cost.Notes, ","), "missing_cumulative_baseline") {
		t.Fatal(result.Cost.Notes)
	}
	second := forkTurn(t, ctx, child)
	if second.Cost.ReportedUSD == nil || *second.Cost.ReportedUSD != 1 || second.Cost.EstimatedUSD == nil {
		t.Fatalf("independent child delta: %+v", second.Cost)
	}
	forkTurn(t, ctx, source)
	if o.Ledger().Entries()[0].ForkLineage != (ForkLineage{}) || o.Ledger().Entries()[0].ReportedUSD == nil || *o.Ledger().Entries()[0].ReportedUSD != 1 {
		t.Fatal("source historical row changed")
	}
	if s := o.Ledger().SummaryFor(SpendingFilter{ForkLineage: lineage}); s.Tasks != 2 || s.UnknownTasks != 1 {
		t.Fatalf("lineage filter: %+v", s)
	}
	grandchild, r, e := o.Fork(ctx, child, allowFork(child))
	if e != nil {
		t.Fatal(e)
	}
	defer runtime.KeepAlive(grandchild)
	if r.Lineage.Depth != 2 || r.Lineage.RootAgentID != source.Status().AgentID || r.Lineage.SourceAgentID != child.Status().AgentID {
		t.Fatal(r)
	}
	if e = child.Close(); e != nil {
		t.Fatal(e)
	}
	forkTurn(t, ctx, source)
	forkTurn(t, ctx, grandchild)
	mu.Lock()
	defer mu.Unlock()
	for _, event := range events {
		if event.AgentID == receipt.AgentID && event.ForkLineage != lineage {
			t.Fatal("event ancestry")
		}
	}
}

func TestNativeForkAdmissionGates(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"missing_authorization", "capability_revoke", "denied", "wrong_instance", "foreign_owner", "cross_provider", "unsupported", "unknown", "unavailable", "closed", "leased", "busy", "authorization_error"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			b := newForkTestBackend()
			o, a, ctx := forkTestTeam(t, b, nil)
			options := allowFork(a)
			kind := error(ErrOwnershipConflict)
			switch name {
			case "missing_authorization":
				options.Authorize = nil
			case "capability_revoke":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) {
					b.capability.Availability = AvailabilityUnavailable
					return true, nil
				}
				kind = ErrUnavailable
			case "denied":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) { return false, nil }
			case "authorization_error":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) {
					return false, errors.New("secret-private-native-id")
				}
				kind = ErrNativeFailure
			case "wrong_instance":
				options.SourceAgentID = "stale"
			case "foreign_owner":
				other, _, _ := forkTestTeam(t, newForkTestBackend(), nil)
				o = other
			case "cross_provider":
				options.Provider = Claude
				kind = ErrUnsupportedFeature
			case "unsupported":
				b.capability.Support = SupportUnsupported
				kind = ErrUnsupportedFeature
			case "unknown":
				b.capability.Support = SupportUnknown
				kind = ErrUnavailable
			case "unavailable":
				b.capability.Availability = AvailabilityUnavailable
				kind = ErrUnavailable
			case "closed":
				_ = a.Close()
				kind = ErrClosed
			case "leased":
				h := newCollaborationTest(t, CollaborationOptions{})
				bindTest(t, h, "p", a)
				if e := h.Attach("p", a); e != nil {
					t.Fatal(e)
				}
				kind = ErrAgentLeased
			case "busy":
				started := make(chan struct{})
				b.run = func(ctx context.Context, _ Request) (Response, error) {
					close(started)
					<-ctx.Done()
					return Response{}, ctx.Err()
				}
				if _, e := a.Message(ctx, "wait"); e != nil {
					t.Fatal(e)
				}
				collabDone(t, started)
				kind = ErrAgentBusy
			}
			child, _, e := o.Fork(ctx, a, options)
			if child != nil || !errors.Is(e, kind) || strings.Contains(e.Error(), "secret-private") {
				t.Fatalf("unexpected fork: %v %v", child, e)
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			if len(b.forks) != 0 {
				t.Fatal("native operation bypassed gate")
			}
		})
	}
	// Required Backend remains sufficient and never gains fork semantics implicitly.
	o, a, ctx := forkTestTeam(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), nil)
	if _, receipt, e := o.Fork(ctx, a, allowFork(a)); !errors.Is(e, ErrUnsupportedFeature) || receipt.State != ForkUnsupported {
		t.Fatal(receipt, e)
	}
}

func TestNativeForkReservationAndAuthorizationReentry(t *testing.T) {
	t.Parallel()

	b := newForkTestBackend()
	o, a, ctx := forkTestTeam(t, b, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	options := allowFork(a)
	options.Authorize = func(ctx context.Context, _ NativeForkAuthorization) (bool, error) {
		_ = o.Status()
		_ = a.Results()
		close(entered)
		select {
		case <-release:
			return true, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	done := make(chan error, 1)
	var child *Agent
	go func() { var e error; child, _, e = o.Fork(ctx, a, options); done <- e }()
	collabDone(t, entered)
	if _, e := a.Message(ctx, "competing"); !errors.Is(e, ErrAgentBusy) {
		t.Fatal(e)
	}
	if _, _, e := o.Fork(ctx, a, allowFork(a)); !errors.Is(e, ErrAgentBusy) {
		t.Fatal(e)
	}
	h := newCollaborationTest(t, CollaborationOptions{})
	if e := h.Attach("p", a); !errors.Is(e, ErrAgentBusy) {
		t.Fatal(e)
	}
	// Another instance can use concurrency-one while authorization waits.
	other, e := o.Start(ctx, "same")
	if e != nil {
		t.Fatal(e)
	}
	defer runtime.KeepAlive(other)
	forkTurn(t, ctx, other)
	close(release)
	if e := collabReceive(t, done); e != nil {
		t.Fatal(e)
	}
	defer runtime.KeepAlive(child)
	bindTest(t, h, "p", a)
	if e := h.Attach("p", a); e != nil {
		t.Fatal(e)
	}
	if e := h.Detach("p"); e != nil {
		t.Fatal(e)
	}
	forkTurn(t, ctx, a)
}

func TestNativeForkCancellationAndPartialCleanup(t *testing.T) {
	t.Parallel()

	for _, boundary := range []string{"capability_close", "final_capability_close", "authorize_close", "authorize_cancel", "native_cancel", "native_partial", "native_bad_receipt", "orchestrator_close"} {
		t.Run(boundary, func(t *testing.T) {
			t.Parallel()

			b := newForkTestBackend()
			o, a, ctx := forkTestTeam(t, b, nil)
			forkCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			options := allowFork(a)
			switch boundary {
			case "capability_close":
				b.onCaps = func() { _ = a.Close() }
			case "final_capability_close":
				count := 0
				b.onCaps = func() {
					count++
					if count == 2 {
						_ = a.Close()
					}
				}
			case "authorize_close":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) { return true, a.Close() }
			case "authorize_cancel":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) { cancel(); return true, nil }
			case "native_cancel":
				b.onFork = func(ctx context.Context, _ NativeForkRequest) (NativeForkResult, error) {
					cancel()
					<-ctx.Done()
					return NativeForkResult{State: ForkUncertain}, ctx.Err()
				}
			case "native_partial":
				b.onFork = func(context.Context, NativeForkRequest) (NativeForkResult, error) {
					return NativeForkResult{State: ForkUncertain}, errors.New("secret-native-fork")
				}
			case "native_bad_receipt":
				b.onFork = func(context.Context, NativeForkRequest) (NativeForkResult, error) { return NativeForkResult{}, nil }
			case "orchestrator_close":
				options.Authorize = func(context.Context, NativeForkAuthorization) (bool, error) { return true, o.Close() }
			}
			child, receipt, e := o.Fork(forkCtx, a, options)
			if e == nil || child != nil || strings.Contains(e.Error(), "secret-native") {
				t.Fatalf("partial accepted: %+v %v", receipt, e)
			}
			if boundary == "native_cancel" && !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
			b.mu.Lock()
			for _, request := range b.forks {
				if b.closes[request.AgentID] != 1 {
					t.Errorf("child cleanup count=%d", b.closes[request.AgentID])
				}
			}
			b.mu.Unlock()
			if !a.Status().Closed {
				forkTurn(t, ctx, a)
			}
		})
	}
}

func TestNativeForkCloseDuringChildInitialization(t *testing.T) {
	t.Parallel()

	for _, wholeTeam := range []bool{false, true} {
		t.Run(fmt.Sprint(wholeTeam), func(t *testing.T) {
			t.Parallel()

			b := newForkTestBackend()
			o, a, ctx := forkTestTeam(t, b, nil)
			entered := make(chan struct{})
			b.onFork = func(ctx context.Context, _ NativeForkRequest) (NativeForkResult, error) {
				close(entered)
				<-ctx.Done()
				return NativeForkResult{State: ForkUncertain}, ctx.Err()
			}
			done := make(chan error, 1)
			go func() {
				child, receipt, e := o.Fork(ctx, a, allowFork(a))
				if child != nil || receipt.State != ForkUncertain || !errors.Is(e, context.Canceled) {
					done <- fmt.Errorf("invalid canceled fork: %+v %v", receipt, e)
					return
				}
				done <- nil
			}()
			collabDone(t, entered)
			closed := make(chan error, 1)
			go func() {
				if wholeTeam {
					closed <- o.Close()
				} else {
					closed <- a.Close()
				}
			}()
			if e := collabReceive(t, closed); e != nil {
				t.Fatal(e)
			}
			if e := collabReceive(t, done); e != nil {
				t.Fatal(e)
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			if len(b.forks) != 1 || b.closes[b.forks[0].AgentID] != 1 || b.closes[a.Status().AgentID] != 1 {
				t.Fatal("partial ownership cleanup")
			}
		})
	}
}
