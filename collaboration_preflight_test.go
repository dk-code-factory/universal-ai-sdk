package agents

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestCollaborationPreflightBundledProviders(t *testing.T) {
	t.Parallel()
	for _, provider := range []Provider{Codex, Claude, Antigravity, OpenCode} {
		t.Run(string(provider), func(t *testing.T) {
			t.Parallel()
			root := filepath.Join(t.TempDir(), "not-created")
			r := &SDKRuntime{Directory: root}
			o, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"worker": {Provider: provider}}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = o.Close() })
			s, err := o.Preflight("worker")
			if err != nil {
				t.Fatal(err)
			}
			for feature, want := range map[Feature]Support{
				FeatureHTTPTools: SupportSupported, FeatureHostCollaboration: SupportSupported,
				FeatureCollaborationInvocation: SupportUnsupported,
			} {
				c := s.Lookup(feature)
				if c.Support != want || c.Availability != AvailabilityUnknown || c.Evidence == "" || c.RuntimeEvidence != "" {
					t.Fatalf("%s: %+v", feature, c)
				}
			}
			if !s.ObservedAt.IsZero() || s.State != "reviewed" || len(r.agents) != 0 || len(o.controllers) != 0 || len(o.Ledger().Entries()) != 0 {
				t.Fatal("preflight created runtime or model work", s)
			}
			if _, err := os.Stat(root); !os.IsNotExist(err) {
				t.Fatal("preflight touched runtime directory", err)
			}
			s.Features[0].Support = SupportUnknown
			next, err := o.Preflight("worker")
			if err != nil || next.Features[0].Support != SupportSupported {
				t.Fatal("snapshot aliased", next, err)
			}
			if _, err := o.Preflight("missing"); err == nil {
				t.Fatal("unknown configured name accepted")
			}
			_ = o.Close()
			if _, err := o.Preflight("worker"); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}

type preflightBackend struct {
	Backend
	snapshot CapabilitySnapshot
	err      error
}

func (b *preflightBackend) Preflight(Provider) (CapabilitySnapshot, error)  { return b.snapshot, b.err }
func (b *preflightBackend) Capabilities(string) (CapabilitySnapshot, error) { return b.snapshot, b.err }

type legacyCapabilityBackend struct{ Backend }

func (b legacyCapabilityBackend) Capabilities(string) (CapabilitySnapshot, error) {
	// Post-start claims cannot be reused as pre-start evidence for an invented ID.
	return CapabilitySnapshot{Features: []Capability{{Feature: FeatureCollaborationInvocation, Support: SupportSupported}}}, nil
}

func TestCollaborationPreflightCustomAndLegacy(t *testing.T) {
	t.Parallel()
	inert := backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		t.Error("preflight submitted model work")
		return Response{}, nil
	})
	claim := Capability{Feature: FeatureCollaborationInvocation, Support: SupportSupported,
		Availability: AvailabilityUnavailable, Evidence: "custom verified work provenance contract", RuntimeEvidence: "cached bridge unavailable"}
	for _, tc := range []struct {
		name    string
		backend Backend
		want    Capability
	}{
		{"legacy", inert, Capability{Feature: FeatureCollaborationInvocation, Support: SupportUnknown, Availability: AvailabilityUnknown}},
		{"capabilities-only", legacyCapabilityBackend{inert}, Capability{Feature: FeatureCollaborationInvocation, Support: SupportUnknown, Availability: AvailabilityUnknown}},
		{"explicit", &preflightBackend{Backend: inert, snapshot: CapabilitySnapshot{Features: []Capability{claim}}}, claim},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, err := New(Options{Backend: tc.backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			s, err := o.Preflight("a")
			if err != nil || !reflect.DeepEqual(s.Lookup(FeatureCollaborationInvocation), tc.want) {
				t.Fatal(s, err)
			}
			if s.Lookup(FeatureHostCollaboration).Support != SupportSupported {
				t.Fatal(s)
			}
			if tc.name == "explicit" {
				s.Features[0].Support = SupportUnsupported
				agent, err := o.Start(context.Background(), "a")
				if err != nil {
					t.Fatal(err)
				}
				defer agent.Close()
				cached, err := agent.Capabilities()
				if err != nil || cached.Lookup(FeatureCollaborationInvocation) != claim {
					t.Fatal(cached, err)
				}
				cached.Features[0].Support = SupportUnknown
				next, _ := o.Preflight("a")
				if next.Lookup(FeatureCollaborationInvocation) != claim {
					t.Fatal("backend cache aliased", next)
				}
			}
		})
	}
	failure := errors.New("cached observation failed")
	o, err := New(Options{Backend: &preflightBackend{Backend: inert, err: failure}, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if _, err := o.Preflight("a"); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	var nilOrchestrator *Orchestrator
	if _, err := nilOrchestrator.Preflight("a"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// Negotiating ordinary HTTP tools must not upgrade originating-work authority.
func TestCollaborationPreflightMatchesInitializedCache(t *testing.T) {
	t.Parallel()
	for _, provider := range []Provider{Codex, Claude, Antigravity, OpenCode} {
		t.Run(string(provider), func(t *testing.T) {
			t.Parallel()
			r := fixtureRuntime(t, provider, "GEMINI_API_KEY=fixture-api-key")
			config := AgentConfig{Provider: provider, Model: "test"}
			if provider == OpenCode {
				config.Model = ""
			}
			if provider == Antigravity {
				config.Billing = API
			}
			o, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"worker": config}})
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := o.Start(ctx, "worker")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			before, err := o.Preflight("worker")
			if err != nil {
				t.Fatal(err)
			}
			cached, err := a.Capabilities()
			if err != nil {
				t.Fatal(err)
			}
			for _, snapshot := range []CapabilitySnapshot{before, cached} {
				c := snapshot.Lookup(FeatureCollaborationInvocation)
				if c.Support != SupportUnsupported || c.Availability != AvailabilityUnknown {
					t.Fatal("native negotiation granted model collaboration authority", snapshot)
				}
				if snapshot.Lookup(FeatureHTTPTools).Support != SupportSupported || snapshot.Lookup(FeatureHostCollaboration).Support != SupportSupported {
					t.Fatal(snapshot)
				}
			}
			if len(a.Results()) != 0 || len(o.Ledger().Entries()) != 0 {
				t.Fatal("query submitted work")
			}
		})
	}
}
