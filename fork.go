package agents

import (
	"context"
	"errors"
	"runtime"
	"time"
)

// ForkLineage records SDK instance ancestry. Zero means an ordinary Start.
// It contains no provider conversation identifiers and remains comparable.
type ForkLineage struct {
	SourceAgentID string `json:"sourceAgentId,omitempty"`
	RootAgentID   string `json:"rootAgentId,omitempty"`
	Depth         uint64 `json:"depth,omitempty"`
}

type ForkState string

const (
	ForkRejected    ForkState = "rejected"
	ForkUnsupported ForkState = "unsupported"
	ForkUnavailable ForkState = "unavailable"
	ForkCreated     ForkState = "created"
	ForkUncertain   ForkState = "uncertain"
)

type ForkGuarantee string

// NativeHistory means the provider's persisted conversation history was branched.
// It promises no copy of a live process, tools, undo history or workspace.
const NativeHistory ForkGuarantee = "native_persisted_history"

// NativeForkAuthorization is an owned, safe description of the proposed fork.
// Returning true grants this one request, not future model/tool approvals.
type NativeForkAuthorization struct {
	SourceAgentID, AgentID string
	Provider               Provider
	Version                string
	Guarantee              ForkGuarantee
	Lineage                ForkLineage
}

type NativeForkOptions struct {
	// SourceAgentID must match source.Status().AgentID exactly.
	SourceAgentID string
	// Provider defaults to the source provider. Cross-provider forks are unsupported.
	Provider Provider
	// Authorize is required, runs outside SDK locks, and must honor ctx. Do not
	// synchronously close the Orchestrator from this initialization callback.
	Authorize func(context.Context, NativeForkAuthorization) (bool, error)
}

// NativeForkResult is the optional backend's acknowledgement. Created requires
// a verified native fork completion, not just submission or replay of history.
type NativeForkResult struct {
	State     ForkState
	Guarantee ForkGuarantee
}

// NativeForkRequest names exact SDK instances. Agent is the owned fresh child
// configuration, including new per-instance tool bindings. Native IDs stay private.
type NativeForkRequest struct {
	SourceAgentID string
	AgentID       string
	Agent         AgentConfig
	Authorized    bool
}

// BackendForker is optional and must also implement BackendCapabilities and
// BackendCloser (or BackendNativeChildrenCloser). Honor ctx; never replay model
// or tool requests. Initialize resources under AgentID, and clean partial startup
// on failure. CloseAgent must also safely clean a partially allocated child.
// Once native delivery is uncertain return ForkUncertain; never auto-retry.
type BackendForker interface {
	ForkAgent(context.Context, NativeForkRequest) (NativeForkResult, error)
}

// NativeForkReceipt records host identities and capability evidence only.
// A failed/uncertain fork may leave provider-persisted history after SDK cleanup.
type NativeForkReceipt struct {
	NativeForkAuthorization
	State      ForkState
	Capability Capability
}

const nativeForkTimeout = 30 * time.Second

// Fork branches an idle, unleased source into a caller-owned independent Agent.
// The source must belong to o. Reservation rejects competing submissions,
// attachment and forks; coordination consumes no model execution slot. Fork
// authorization and initialization use ctx with a thirty-second limit; callbacks
// and backends must honor it. Failed initialization then performs separate bounded
// cleanup, with separate backend and workspace cleanup deadlines.
// A successful child inherits the configured source template. Managed children
// receive their own workspace; explicit caller directories remain shared. It
// receives fresh tool bindings, and is never attached or substituted automatically.
func (o *Orchestrator) Fork(ctx context.Context, source *Agent, options NativeForkOptions) (child *Agent, receipt NativeForkReceipt, err error) {
	defer runtime.KeepAlive(source)
	receipt.State = ForkRejected
	if ctx == nil {
		return nil, receipt, typed(ErrUnavailable, "fork context is required")
	}
	if o == nil || source == nil || source.c == nil {
		return nil, receipt, ErrClosed
	}
	c := source.c
	if c.team != o || options.SourceAgentID == "" || options.SourceAgentID != c.id {
		return nil, receipt, typed(ErrOwnershipConflict, "fork source instance is not owned by this request")
	}
	provider := options.Provider
	if provider == "" {
		provider = c.config.Provider
	}
	if provider != c.config.Provider {
		receipt.State = ForkUnsupported
		return nil, receipt, typed(ErrUnsupportedFeature, "cross-provider native forks are unsupported")
	}
	ctx, cancel := context.WithTimeout(ctx, nativeForkTimeout)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, receipt, ErrClosed
	}
	if c.lease != nil {
		c.mu.Unlock()
		return nil, receipt, ErrAgentLeased
	}
	if c.interruptLost {
		c.mu.Unlock()
		return nil, receipt, typed(ErrConversationLost, "fork source is uncertain")
	}
	if c.forkReserved || c.unfinishedLocked() {
		c.mu.Unlock()
		return nil, receipt, ErrAgentBusy
	}
	c.forkReserved = true
	lineage := ForkLineage{SourceAgentID: c.id, RootAgentID: c.lineage.RootAgentID, Depth: c.lineage.Depth + 1}
	if lineage.RootAgentID == "" {
		lineage.RootAgentID = c.id
	}
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.forkReserved = false; c.mu.Unlock() }()
	if err = ctx.Err(); err != nil {
		return nil, receipt, nativeFailure(provider, "fork", err)
	}
	b, ok := o.backend.(BackendForker)
	if !ok {
		receipt.State = ForkUnsupported
		return nil, receipt, typed(ErrUnsupportedFeature, "backend has no native fork operation")
	}
	if _, ok := o.backend.(BackendCloser); !ok {
		if _, ok = o.backend.(BackendNativeChildrenCloser); !ok {
			receipt.State = ForkUnsupported
			return nil, receipt, typed(ErrUnsupportedFeature, "native fork requires child cleanup ownership")
		}
	}
	caps, ok := o.backend.(BackendCapabilities)
	if !ok {
		receipt.State = ForkUnsupported
		return nil, receipt, typed(ErrUnsupportedFeature, "backend has no reviewed native fork capability")
	}
	snapshot, err := caps.Capabilities(c.id)
	if err != nil {
		receipt.State = ForkUnavailable
		return nil, receipt, nativeFailure(provider, "fork", err)
	}
	receipt.Capability = snapshot.Lookup(FeatureFork)
	if receipt.Capability.Support == SupportUnsupported {
		receipt.State = ForkUnsupported
		return nil, receipt, typed(ErrUnsupportedFeature, "native fork is unsupported")
	}
	if receipt.Capability.Support != SupportSupported || receipt.Capability.Availability != AvailabilityAvailable || snapshot.Provider != provider || snapshot.Version == "" || receipt.Capability.Evidence == "" || snapshot.State == "lost" {
		receipt.State = ForkUnavailable
		return nil, receipt, typed(ErrUnavailable, "verified native fork is not available")
	}
	receipt.NativeForkAuthorization = NativeForkAuthorization{SourceAgentID: c.id, AgentID: newID(), Provider: provider, Version: snapshot.Version, Guarantee: NativeHistory, Lineage: lineage}
	if e := ctx.Err(); e != nil {
		return nil, receipt, nativeFailure(provider, "fork", e)
	}
	if options.Authorize == nil {
		return nil, receipt, typed(ErrOwnershipConflict, "explicit native fork authorization is required")
	}
	allowed, authErr := options.Authorize(ctx, receipt.NativeForkAuthorization)
	if authErr != nil {
		return nil, receipt, nativeFailure(provider, "fork_authorize", authErr)
	}
	if !allowed {
		return nil, receipt, typed(ErrOwnershipConflict, "native fork was not authorized")
	}
	if err = ctx.Err(); err != nil {
		return nil, receipt, nativeFailure(provider, "fork", err)
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, receipt, ErrClosed
	}
	// Re-read cached support after host policy returns: it may have been revoked
	// or the native source lost while authorization was pending.
	current, capErr := caps.Capabilities(c.id)
	capability := current.Lookup(FeatureFork)
	if capErr != nil {
		receipt.State = ForkUnavailable
		return nil, receipt, nativeFailure(provider, "fork", capErr)
	}
	if current.Provider != provider || current.Version != receipt.Version || current.State == "lost" || capability.Support != SupportSupported || capability.Availability != AvailabilityAvailable || capability.Evidence != receipt.Capability.Evidence {
		receipt.State = ForkUnavailable
		return nil, receipt, typed(ErrUnavailable, "native fork capability changed during authorization")
	}
	if e := ctx.Err(); e != nil {
		return nil, receipt, nativeFailure(provider, "fork", e)
	}
	// startInstance rechecks Orchestrator ownership and links shutdown before side effects.
	result := NativeForkResult{}
	attempted := false
	controller, startErr := o.startInstance(ctx, c.name, receipt.AgentID, lineage, func(initCtx context.Context, request Request) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		var sourceErr error
		if c.closed {
			sourceErr = ErrClosed
		} else if c.lease != nil {
			sourceErr = ErrAgentLeased
		} else if !c.forkReserved || c.unfinishedLocked() {
			sourceErr = ErrAgentBusy
		} else if c.interruptLost {
			sourceErr = typed(ErrConversationLost, "fork source is uncertain")
		}
		c.mu.Unlock()
		if sourceErr != nil {
			return sourceErr
		}
		if e := initCtx.Err(); e != nil {
			return e
		}
		var e error
		attempted = true
		result, e = b.ForkAgent(initCtx, NativeForkRequest{SourceAgentID: c.id, AgentID: request.AgentID, Agent: request.Agent, Authorized: true})
		if e != nil {
			return e
		}
		if result.State != ForkCreated || result.Guarantee != NativeHistory {
			return typed(ErrProtocolFailure, "native fork did not confirm history branching")
		}
		return nil
	})
	if startErr != nil {
		receipt.State = ForkUnavailable
		if result.State == ForkUncertain || result.State == ForkCreated || (attempted && !errors.Is(startErr, ErrUnsupportedFeature) && !errors.Is(startErr, ErrUnavailable)) {
			receipt.State = ForkUncertain
		}
		if errors.Is(startErr, ErrUnsupportedFeature) {
			receipt.State = ForkUnsupported
		}
		return nil, receipt, nativeFailure(provider, "fork", startErr)
	}
	receipt.State = ForkCreated
	child = &Agent{c: controller}
	runtime.SetFinalizer(child, func(a *Agent) { a.c.shutdown() })
	return child, receipt, nil
}
