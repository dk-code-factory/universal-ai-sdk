package agents

import (
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"time"
)

// Support describes the reviewed shared adapter, independently of runtime
// negotiation or a particular model's ability to perform the requested task.
type Support string

const (
	SupportUnknown     Support = "unknown"
	SupportSupported   Support = "supported"
	SupportUnsupported Support = "unsupported"
)

type Availability string

const (
	AvailabilityUnknown     Availability = "unknown"
	AvailabilityAvailable   Availability = "available"
	AvailabilityUnavailable Availability = "unavailable"
)

type Feature string

const (
	FeatureImages             Feature = "images"
	FeatureResources          Feature = "embedded_resources"
	FeatureResourceLinks      Feature = "resource_links"
	FeatureStructuredOutput   Feature = "structured_output"
	FeatureStreaming          Feature = "streaming"
	FeatureHTTPTools          Feature = "http_mcp"
	FeatureInstructions       Feature = "instructions"
	FeatureQuestions          Feature = "native_questions"
	FeatureModelSelection     Feature = "model_selection"
	FeatureInterrupt          Feature = "interrupt"
	FeatureFork               Feature = "fork"
	FeatureResume             Feature = "resume"
	FeatureWorkspaceIsolation Feature = "workspace_isolation"
	FeatureNativeChildren     Feature = "native_children"
)

const (
	// FeatureHostCollaboration covers SDK host-controlled coordination, not
	// admission readiness or model authority to invoke privileged operations.
	FeatureHostCollaboration Feature = "host_collaboration"
	// FeatureCollaborationInvocation requires verified originating SDK work.
	// Ordinary HTTP tool support and native children do not establish it.
	FeatureCollaborationInvocation Feature = "collaboration_invocation"
)

// Capability separates adapter support from observed runtime availability.
// Evidence and RuntimeEvidence name SDK-owned contracts/observations, never raw
// provider payloads. Unknown is not a promise that a submission will succeed.
type Capability struct {
	Feature         Feature
	Support         Support
	Availability    Availability
	Evidence        string
	RuntimeEvidence string
}

// CapabilitySnapshot is an owned copy. BindingFeatures describes the reviewed
// native manifest, which can include features absent from the shared adapter.
// State is reviewed, unknown, initialized or lost. ObservedAt is the most recent
// cached observation; this API does not check current credentials or entitlement.
type CapabilitySnapshot struct {
	Provider        Provider
	Version         string
	Protocol        string
	BindingFeatures []string
	Features        []Capability
	State           string
	ObservedAt      time.Time
}

func (s CapabilitySnapshot) Lookup(f Feature) Capability {
	for _, c := range s.Features {
		if c.Feature == f {
			return c
		}
	}
	return Capability{Feature: f, Support: SupportUnknown, Availability: AvailabilityUnknown}
}

// ReviewedCapabilities is pure: it reads embedded reviewed binding metadata and
// adapter contracts. It never reads credentials, installs, starts a process or
// invokes a model. Supported content remains subject to the documented subsets.
func ReviewedCapabilities(p Provider) (CapabilitySnapshot, error) {
	var manifest struct {
		Bindings map[Provider]struct {
			Version      string   `json:"version"`
			Protocol     string   `json:"protocol"`
			Capabilities []string `json:"capabilities"`
		} `json:"bindings"`
	}
	_ = json.Unmarshal(bindingManifest, &manifest)
	b, ok := manifest.Bindings[p]
	if !ok {
		return CapabilitySnapshot{}, &Error{Kind: ErrUnsupportedFeature, Operation: "capabilities"}
	}
	s := CapabilitySnapshot{Provider: p, Version: b.Version, Protocol: b.Protocol, BindingFeatures: append([]string(nil), b.Capabilities...), State: "reviewed"}
	for _, f := range []Feature{FeatureImages, FeatureResources, FeatureResourceLinks, FeatureStructuredOutput, FeatureStreaming, FeatureHTTPTools, FeatureHostCollaboration, FeatureCollaborationInvocation, FeatureInstructions, FeatureQuestions, FeatureModelSelection, FeatureInterrupt, FeatureFork, FeatureResume, FeatureWorkspaceIsolation, FeatureNativeChildren} {
		supported := true
		switch f {
		case FeatureCollaborationInvocation:
			supported = false
		case FeatureNativeChildren:
			supported = p == Codex || p == Claude
		case FeatureResources:
			supported = p != Codex
		case FeatureResourceLinks:
			supported = p == Antigravity
		case FeatureStructuredOutput:
			supported = p == Codex || p == Claude
		case FeatureQuestions:
			supported = p == Codex || p == Claude || p == OpenCode
		case FeatureInterrupt:
			supported = p == Codex || p == OpenCode
		case FeatureFork:
			supported = p == Codex || p == Claude
		case FeatureResume, FeatureWorkspaceIsolation:
			supported = false
		}
		support := SupportSupported
		if !supported {
			support = SupportUnsupported
		}
		evidence := "shared adapter; contracts/" + string(p) + "/" + b.Version
		if f == FeatureFork && p != OpenCode {
			evidence = "contracts/" + string(p) + "/" + b.Version + "/fork-contract.json"
		}
		if f == FeatureCollaborationInvocation {
			evidence = "shared adapter; collaboration_tools.go originating-work boundary"
		}
		if f == FeatureHostCollaboration {
			evidence = "shared SDK host-controlled collaboration; admission and host policy required"
		}
		if f == FeatureWorkspaceIsolation {
			evidence = "shared adapter; contracts/workspace-isolation.json"
		}
		s.Features = append(s.Features, Capability{Feature: f, Support: support, Availability: AvailabilityUnknown, Evidence: evidence})
	}
	return s, nil
}

// BackendPreflight optionally supplies reviewed support and cached observations
// before agent startup. It must not install, authenticate, start a process, submit
// prompts or probe a peer. Claims of collaboration invocation support require
// verified originating-work evidence, never IDs, tokens, timing or child metadata.
// Backends without this interface remain unknown, including decorators that only
// forward BackendCapabilities. Provider identity alone grants no native claims.
type BackendPreflight interface {
	Preflight(provider Provider) (CapabilitySnapshot, error)
}

// Preflight returns reviewed metadata without setting up a runtime or agent.
// Availability remains unknown; this is not an authentication or readiness check.
func (r *SDKRuntime) Preflight(provider Provider) (CapabilitySnapshot, error) {
	return ReviewedCapabilities(provider)
}

// Preflight queries cached capabilities for a configured name before Start.
// It never creates a workspace, installs tools or invokes a model. Use
// Agent.Capabilities after Start for that exact instance's cached observations.
// Host collaboration support does not prove a Room/Connection/Pipeline is ready.
func (o *Orchestrator) Preflight(name string) (CapabilitySnapshot, error) {
	if o == nil {
		return CapabilitySnapshot{}, ErrClosed
	}
	o.mu.Lock()
	closed := o.closed
	config, ok := o.configs[name]
	o.mu.Unlock()
	if closed {
		return CapabilitySnapshot{}, ErrClosed
	}
	if !ok {
		return CapabilitySnapshot{}, fmt.Errorf("unknown agent %q", name)
	}
	s := CapabilitySnapshot{Provider: config.Provider, State: "unknown"}
	if b, ok := o.backend.(BackendPreflight); ok {
		var err error
		s, err = b.Preflight(config.Provider)
		if err != nil {
			return CapabilitySnapshot{}, err
		}
	}
	return withHostCollaboration(s), nil
}

func withHostCollaboration(s CapabilitySnapshot) CapabilitySnapshot {
	s = cloneCapabilities(s)
	host := Capability{Feature: FeatureHostCollaboration, Support: SupportSupported,
		Availability: AvailabilityUnknown,
		Evidence:     "shared SDK host-controlled collaboration; admission and host policy required"}
	for i := range s.Features {
		if s.Features[i].Feature == host.Feature {
			s.Features[i] = host
			return s
		}
	}
	s.Features = append(s.Features, host)
	return s
}

// BackendCapabilities optionally supplies cached observations for a logical
// agent. It must not start processes, authenticate, install or submit model work.
// Backend remains unchanged; implementing this does not imply optional native
// interrupt, fork or resume operations exist.
type BackendCapabilities interface {
	Capabilities(agentID string) (CapabilitySnapshot, error)
}

// Capabilities returns cached backend observations. Custom backends without the
// optional interface report unknown rather than inheriting SDKRuntime claims.
func (a *Agent) Capabilities() (CapabilitySnapshot, error) {
	defer runtime.KeepAlive(a)
	if a == nil || a.c == nil {
		return CapabilitySnapshot{}, ErrClosed
	}
	c := a.c
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return CapabilitySnapshot{}, ErrClosed
	}
	if b, ok := c.team.backend.(BackendCapabilities); ok {
		snapshot, err := b.Capabilities(c.id)
		c.mu.Lock()
		lost := c.interruptLost
		c.mu.Unlock()
		if lost {
			snapshot = cloneCapabilities(snapshot)
			snapshot.State = "lost"
			for i := range snapshot.Features {
				if snapshot.Features[i].Support == SupportSupported {
					snapshot.Features[i].Availability = AvailabilityUnavailable
					snapshot.Features[i].RuntimeEvidence = "interruption left conversation uncertain"
				}
			}
		}
		return withHostCollaboration(snapshot), err
	}
	return withHostCollaboration(CapabilitySnapshot{Provider: c.config.Provider, State: "unknown"}), nil
}

type capabilityCache struct {
	mu       sync.Mutex
	snapshot CapabilitySnapshot
}

func cloneCapabilities(s CapabilitySnapshot) CapabilitySnapshot {
	s.BindingFeatures = append([]string(nil), s.BindingFeatures...)
	s.Features = append([]Capability(nil), s.Features...)
	return s
}
func (n *nativeAgent) observeCapability(f Feature, advertised *bool, evidence string) {
	n.capabilities.mu.Lock()
	defer n.capabilities.mu.Unlock()
	s := &n.capabilities.snapshot
	for i := range s.Features {
		c := &s.Features[i]
		if c.Feature != f {
			continue
		}
		c.Availability = AvailabilityUnknown
		if advertised != nil {
			c.Availability = AvailabilityUnavailable
			if *advertised {
				c.Availability = AvailabilityAvailable
			}
		}
		c.RuntimeEvidence = evidence
	}
	s.ObservedAt = time.Now()
}
func (n *nativeAgent) capabilityState(state string) {
	n.capabilities.mu.Lock()
	defer n.capabilities.mu.Unlock()
	n.capabilities.snapshot.State = state
	n.capabilities.snapshot.ObservedAt = time.Now()
}

// Capabilities reads cached negotiation for an initialized agent. Missing or
// closed logical agents return ErrUnavailable. It never calls a native peer.
func (r *SDKRuntime) Capabilities(id string) (CapabilitySnapshot, error) {
	r.mu.Lock()
	n := r.agents[id]
	r.mu.Unlock()
	if n == nil {
		return CapabilitySnapshot{}, &Error{Kind: ErrUnavailable, Operation: "capabilities"}
	}
	n.capabilities.mu.Lock()
	s := cloneCapabilities(n.capabilities.snapshot)
	n.capabilities.mu.Unlock()
	// Transport death can precede the next Run. Reflect it without probing/replay.
	lost := s.State == "lost"
	if n.conn != nil {
		select {
		case <-n.conn.done:
			lost = true
		default:
		}
	}
	if lost {
		s.State = "lost"
		for i := range s.Features {
			if s.Features[i].Support == SupportSupported {
				s.Features[i].Availability = AvailabilityUnavailable
				s.Features[i].RuntimeEvidence = "native conversation lost or uncertain"
			}
		}
	}
	return s, nil
}
