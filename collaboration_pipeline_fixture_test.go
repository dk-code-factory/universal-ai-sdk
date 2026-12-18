package agents

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func newPipelineAssignedFixture(t *testing.T, prebound bool, concurrency int, opts collaborationOptions, adjust func(*collaborationOptions), backend ...Backend) *assignedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	f := &assignedFixture{observed: make(chan Event, 1024), input: make(chan AssignedWork, 8), proposals: make(chan WorkStatusProposal, 16), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 32), decisions: make(chan CoordinatorDecision, 16), cancel: cancel}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			if f.h != nil {
				_ = f.h.Close()
			}
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(collabTestWait):
			t.Error("assigned cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	if opts.AssignedWork == nil {
		opts.AssignedWork = &AssignedWorkOptions{}
	}
	opts.AssignedWork.Proposals = f.proposals
	opts.Control = f.control
	opts.EventCapacity = 1024
	opts.WorkTimeout = 60 * time.Second
	if adjust != nil {
		adjust(&opts)
	}
	var err error
	f.h, err = newCollaboration(ctx, opts)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	operations := RoomOperations()
	aliases := []string{"a", "b", "supervisor"}
	if opts.Connection != nil {
		operations = ConnectionOperations()
		aliases = []string{"a", "b"}
	}
	bridge := mustBridge(t, operations...)
	configs := make(map[string]AgentConfig)
	for _, alias := range aliases {
		tools := []Tool{bridge.Tool()}
		name := "same"
		if prebound {
			name = alias
			tools, err = f.h.Tools(alias, operations...)
			if err != nil {
				t.Fatal(err)
			}
		}
		configs[name] = AgentConfig{Provider: Codex, Tools: tools}
	}
	b := toolSessionBackend(f.sessions)
	if len(backend) > 0 {
		b = backend[0]
	}
	f.team, err = New(Options{Backend: b, Concurrency: concurrency, Agents: configs, Prices: testPrices(), OnEvent: func(e Event) {
		select {
		case f.observed <- e:
		default:
		}
	}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	for _, alias := range aliases {
		name := "same"
		if prebound {
			name = alias
		}
		a, err := f.team.Start(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if err := bridge.Bind(f.h, alias, a); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func pipelineOwnershipOptions(o *collaborationOptions) { ownershipOptions(&o.CollaborationOptions) }
