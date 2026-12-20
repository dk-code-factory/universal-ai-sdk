package agents

// DefaultBilling reports the native runtime's classification for an unspecified
// billing mode. OpenCode owns its integrations and cannot promise a billing route.
func (*SDKRuntime) DefaultBilling(provider Provider) BillingMode {
	if provider == Codex || provider == Claude || provider == Antigravity {
		return Subscription
	}
	return UnknownBilling
}

// ValidateAgentConfig performs native construction-time checks without starting
// a runtime. Common validation remains the orchestrator's responsibility; full
// native option validation also runs during native initialization.
func (*SDKRuntime) ValidateAgentConfig(config AgentConfig) error {
	if config.OutputSchema != nil && (config.Provider == Antigravity || config.Provider == OpenCode) {
		return nativeFailure(config.Provider, "configure", ErrUnsupportedOutputSchema)
	}
	if config.Provider == OpenCode {
		return validateNativeOptions(config)
	}
	return nil
}
