package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// Forward configuration without implicitly forwarding any other optional method.
type configuredBackend struct {
	Backend
	BackendConfigurator
}

type runOnlyBackend struct{ backend Backend }

func (b runOnlyBackend) Run(ctx context.Context, request Request, emit func(Event)) (Response, error) {
	return b.backend.Run(ctx, request, emit)
}

func TestBackendConfigurationBilling(t *testing.T) {
	t.Parallel()
	for _, provider := range []Provider{Codex, Claude, Antigravity, OpenCode} {
		for _, billing := range []BillingMode{"", UnknownBilling, API, Subscription} {
			t.Run(string(provider)+"/"+string(billing), func(t *testing.T) {
				t.Parallel()
				runtime := &SDKRuntime{}
				var direct AgentConfig
				for i, backend := range []Backend{runtime, configuredBackend{runtime, runtime}} {
					team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: provider, Billing: billing}}})
					if provider == OpenCode && (billing == API || billing == Subscription) {
						if !errors.Is(err, ErrUnsupportedFeature) {
							t.Fatal("accepted OpenCode billing guarantee", err)
						}
						continue
					}
					if err != nil {
						t.Fatal(err)
					}
					defer team.Close()
					want := billing
					if want == "" {
						want = Subscription
						if provider == OpenCode {
							want = UnknownBilling
						}
					}
					if team.configs["a"].Billing != want {
						t.Fatal(team.configs["a"].Billing, want)
					}
					if i == 0 {
						direct = team.configs["a"]
					} else if !reflect.DeepEqual(direct, team.configs["a"]) {
						t.Fatal("forwarding changed configuration")
					}
				}
			})
		}
	}
}

func TestBackendConfigurationEarlyRejection(t *testing.T) {
	t.Parallel()
	for _, config := range []AgentConfig{
		{Provider: Antigravity, OutputSchema: countOutputSchema()},
		{Provider: OpenCode, OutputSchema: countOutputSchema()},
		{Provider: OpenCode, Native: map[string]any{"unsupported": true}},
	} {
		root := filepath.Join(t.TempDir(), "must-not-create")
		runtime := &SDKRuntime{Directory: root}
		for _, backend := range []Backend{runtime, configuredBackend{runtime, runtime}, struct{ *SDKRuntime }{runtime}} {
			_, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": config}})
			if !errors.Is(err, ErrUnsupportedFeature) || (config.OutputSchema != nil && !errors.Is(err, ErrUnsupportedOutputSchema)) {
				t.Fatal("native policy was not forwarded", config.Provider, err)
			}
		}
		if _, err := os.Stat(root); !os.IsNotExist(err) || runtime.agents != nil || runtime.initializing != nil {
			t.Fatal("construction touched native runtime", err)
		}
	}
}

func TestBackendConfigurationLegacyPolicy(t *testing.T) {
	t.Parallel()
	backend := runOnlyBackend{&SDKRuntime{}}
	for _, provider := range []Provider{Codex, Claude, Antigravity, OpenCode} {
		for _, billing := range []BillingMode{"", API, Subscription, UnknownBilling} {
			team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: provider, Billing: billing, OutputSchema: countOutputSchema()}}})
			if err != nil {
				t.Fatal("legacy backend acquired native policy", err)
			}
			want := billing
			if want == "" {
				want = UnknownBilling
			}
			if team.configs["a"].Billing != want {
				t.Fatal(team.configs["a"].Billing, want)
			}
			team.Close()
		}
	}
}

type mutatingConfiguration struct{ billing BillingMode }

func (b mutatingConfiguration) DefaultBilling(Provider) BillingMode { return b.billing }
func (mutatingConfiguration) ValidateAgentConfig(config AgentConfig) error {
	config.Native["nested"].(map[string]any)["value"] = "validator"
	config.Tools[0].Name = "validator"
	config.Tools[0].InputSchema["type"] = "string"
	config.OutputSchema["type"] = "string"
	config.Billing = API
	return nil
}

func TestBackendConfigurationOwnershipAndCommonValidation(t *testing.T) {
	t.Parallel()
	config := AgentConfig{Provider: Codex, Native: map[string]any{"nested": map[string]any{"value": "original"}}, OutputSchema: countOutputSchema(), Tools: []Tool{{Name: "tool", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}}}
	backend := configuredBackend{runOnlyBackend{&SDKRuntime{}}, mutatingConfiguration{Subscription}}
	team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	config.Native["nested"].(map[string]any)["value"] = "caller"
	config.Tools[0].InputSchema["type"] = "string"
	config.OutputSchema["type"] = "string"
	stored := team.configs["a"]
	if stored.Native["nested"].(map[string]any)["value"] != "original" || stored.Tools[0].Name != "tool" || stored.Tools[0].InputSchema["type"] != "object" || stored.OutputSchema["type"] != "object" || stored.Billing != Subscription {
		t.Fatal("configuration mutation crossed ownership boundary", stored)
	}
	for _, change := range []func(*AgentConfig){
		func(c *AgentConfig) { c.Provider = "invalid" },
		func(c *AgentConfig) { c.Billing = "invalid" },
		func(c *AgentConfig) { c.OutputSchema = map[string]any{"type": "invalid"} },
		func(c *AgentConfig) { c.Tools[0].Execute = nil },
		func(c *AgentConfig) { c.Native["invalid"] = make(chan int) },
	} {
		candidate := copyConfig(stored)
		change(&candidate)
		if invalid, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": candidate}}); err == nil {
			invalid.Close()
			t.Fatal("configurator bypassed common validation")
		}
	}
}

type invalidBillingDefault struct{ *SDKRuntime }

func (invalidBillingDefault) DefaultBilling(Provider) BillingMode { return "invalid" }

func TestBackendConfigurationInvalidDefault(t *testing.T) {
	t.Parallel()
	team, err := New(Options{Backend: invalidBillingDefault{&SDKRuntime{}}, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if team != nil {
		defer team.Close()
	}
	if err == nil || err.Error() != "agent a: invalid billing mode" {
		t.Fatal("invalid backend billing default was not rejected as invalid billing", err)
	}
}

type lifecycleConfiguredBackend struct{ configuredBackend }

func (b lifecycleConfiguredBackend) Start(ctx context.Context, request Request) error {
	return b.Backend.(BackendStarter).Start(ctx, request)
}
func (b lifecycleConfiguredBackend) CloseAgent(ctx context.Context, id string) error {
	return b.Backend.(BackendCloser).CloseAgent(ctx, id)
}
func (b lifecycleConfiguredBackend) Capabilities(id string) (CapabilitySnapshot, error) {
	return b.Backend.(BackendCapabilities).Capabilities(id)
}

func TestBackendConfigurationOptionalForwarding(t *testing.T) {
	t.Parallel()
	runtime := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=test")
	configurationOnly := configuredBackend{runtime, runtime}
	if _, ok := any(configurationOnly).(BackendStarter); ok {
		t.Fatal("configuration forwarding exposed lifecycle")
	}
	if _, ok := any(configurationOnly).(BackendCapabilities); ok {
		t.Fatal("configuration forwarding exposed capabilities")
	}
	backend := lifecycleConfiguredBackend{configurationOnly}
	team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Antigravity, Billing: API, Model: "test", Directory: t.TempDir()}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	agent, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	id := agent.c.id
	snapshot, err := agent.Capabilities()
	if err != nil || snapshot.State != "initialized" || snapshot.Provider != Antigravity {
		t.Fatal("explicit forwarding lost initialization/capabilities", snapshot, err)
	}
	if len(team.ledger.Entries()) != 0 || agent.c.ran {
		t.Fatal("initialization submitted model work")
	}
	if err := agent.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.Capabilities(id); !errors.Is(err, ErrUnavailable) {
		t.Fatal("explicit close was not forwarded", err)
	}
}

type untrustedConfiguredContent struct{ configuredBackend }

func (untrustedConfiguredContent) ValidateContent(Request) error {
	return &Error{Kind: ErrAuthenticationRequired, message: "arbitrary decorator diagnostic"}
}

func TestBackendConfigurationDoesNotGrantNativeTrust(t *testing.T) {
	t.Parallel()
	runtime := &SDKRuntime{}
	backend := untrustedConfiguredContent{configuredBackend{runtime, runtime}}
	if err := checkBackendContent(backend, Request{Agent: AgentConfig{Provider: Codex}}); err != ErrUnsupportedContent {
		t.Fatal("configuration forwarding trusted decorator error", err)
	}
}
