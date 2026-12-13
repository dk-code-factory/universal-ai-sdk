// Package collabfixture supplies cooperative offline fixtures using only the
// SDK's public interfaces. It does not implement collaboration policy or patterns.
package collabfixture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// ErrCallLimit means the fixture's finite Backend.Run history is full.
var ErrCallLimit = errors.New("fixture backend call limit reached")

// Script runs synchronously with the SDK's actual Backend.Run context, request,
// and emitter. It must honor cancellation and synchronize any captured state.
// Responses and accounting are explicitly synthetic; the SDK owns task outcomes,
// host status, admission and ledger recording.
type Script func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error)

// Call records an observed Backend.Run entry, not SDK admission or semantic
// order. It contains no retained tool handlers, context or model content.
type Call struct {
	Ordinal int
	agents.Correlation
	AgentID string
	TaskID  string
}

// Backend calls its script outside its mutex and starts no workers. Different
// agents may invoke the script concurrently; this fixture adds no execution gate.
type Backend struct {
	mu       sync.Mutex
	maxCalls int
	script   Script
	calls    []Call
}

// NewBackend requires a positive finite history capacity and a non-nil script.
// Once full, Run returns ErrCallLimit without invoking the script or evicting
// earlier calls. The SDK still owns accounting for any accepted task that fails.
func NewBackend(maxCalls int, script Script) (*Backend, error) {
	if maxCalls <= 0 || script == nil {
		return nil, errors.New("fixture backend needs a positive call limit and script")
	}
	return &Backend{maxCalls: maxCalls, script: script}, nil
}

func (b *Backend) Run(ctx context.Context, request agents.Request, emit func(agents.Event)) (agents.Response, error) {
	b.mu.Lock()
	if len(b.calls) >= b.maxCalls || b.script == nil {
		b.mu.Unlock()
		return agents.Response{}, ErrCallLimit
	}
	b.calls = append(b.calls, Call{Ordinal: len(b.calls) + 1, Correlation: request.Correlation, AgentID: request.AgentID, TaskID: request.TaskID})
	b.mu.Unlock()
	return b.script(ctx, request, emit)
}

// Calls returns an independent copy in observed Backend.Run entry order.
func (b *Backend) Calls() []Call {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Call(nil), b.calls...)
}

// ExecuteTool invokes an exact prepared tool from the current Script request.
// Pass that Script's actual Run context unchanged: this function neither creates
// authority nor saves it for later use. Generated tools perform their own SDK
// authorization and schema checks; ordinary tool handlers keep their contract.
func ExecuteTool(ctx context.Context, request agents.Request, name string, input json.RawMessage) (any, error) {
	for _, tool := range request.Agent.Tools {
		if tool.Name == name {
			if tool.Execute == nil {
				return nil, fmt.Errorf("fixture tool %q has no handler", name)
			}
			return tool.Execute(ctx, input)
		}
	}
	return nil, fmt.Errorf("fixture tool %q is not prepared", name)
}
