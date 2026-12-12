package agents

import "context"

// ForkAgent initializes one independent owned native instance. Source and child
// identifiers are SDK IDs; native conversation identifiers never leave runtime.
func (r *SDKRuntime) ForkAgent(ctx context.Context, request NativeForkRequest) (receipt NativeForkResult, err error) {
	receipt.State = ForkRejected
	if ctx == nil {
		return receipt, typed(ErrUnavailable, "fork context is required")
	}
	if !request.Authorized || request.SourceAgentID == "" || request.AgentID == "" || request.SourceAgentID == request.AgentID {
		return receipt, typed(ErrOwnershipConflict, "authorized distinct source and child instances are required")
	}
	r.mu.Lock()
	source := r.agents[request.SourceAgentID]
	r.mu.Unlock()
	if source == nil {
		receipt.State = ForkUnavailable
		return receipt, typed(ErrUnavailable, "fork source is not initialized")
	}
	if request.Agent.Provider != source.config.Provider || source.config.Provider == Antigravity {
		receipt.State = ForkUnsupported
		return receipt, typed(ErrUnsupportedFeature, "native fork provider is unsupported")
	}
	if !source.gate.TryLock() {
		return receipt, ErrAgentBusy
	}
	defer source.gate.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(source.conn.ctx, cancel)
	defer stop()
	if err := ctx.Err(); err != nil {
		return receipt, err
	}
	if source.failed || source.conn.ctx.Err() != nil {
		receipt.State = ForkUnavailable
		return receipt, typed(ErrConversationLost, "native fork source is lost")
	}
	if source.conversation == "" {
		receipt.State = ForkUnavailable
		return receipt, typed(ErrUnavailable, "native fork source history is not established")
	}
	if source.router != nil {
		s := source.router.snapshot()
		if s.ObservationLost || s.Err != nil {
			receipt.State = ForkUnavailable
			return receipt, typed(ErrConversationLost, "native source observation is uncertain")
		}
		for _, child := range s.Children {
			if !child.Terminal && child.State != NativeChildIdle {
				return receipt, ErrAgentBusy
			}
		}
	}
	// This also gates direct optional-backend use against unknown availability.
	caps, e := r.Capabilities(request.SourceAgentID)
	if e != nil {
		receipt.State = ForkUnavailable
		return receipt, e
	}
	feature := caps.Lookup(FeatureFork)
	if feature.Support != SupportSupported || feature.Availability != AvailabilityAvailable {
		receipt.State = ForkUnavailable
		return receipt, typed(ErrUnavailable, "native fork source capability is not available")
	}
	// Child startup owns only its new process, endpoint and router. On uncertain
	// native delivery, startup closes those resources, never the source instance.
	receipt.State = ForkUncertain
	err = r.startAgent(ctx, Request{AgentID: request.AgentID, Agent: request.Agent}, source.conversation)
	if err != nil {
		return receipt, nativeFailure(request.Agent.Provider, "fork", err)
	}
	receipt.State, receipt.Guarantee = ForkCreated, NativeHistory
	return receipt, nil
}
