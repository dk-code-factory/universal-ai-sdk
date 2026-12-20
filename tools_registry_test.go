package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

type countedToolSchema struct{ calls *atomic.Int32 }

func (s countedToolSchema) MarshalJSON() ([]byte, error) {
	s.calls.Add(1)
	return []byte(`{"type":"integer","minimum":1,"maximum":10}`), nil
}

func TestPreparedToolRegistrySnapshotAndConcurrentInvocation(t *testing.T) {
	t.Parallel()
	var marshals, calls atomic.Int32
	properties := map[string]any{"value": countedToolSchema{&marshals}}
	required := []string{"value"}
	definitions := []Tool{{Name: "original", Description: "Original description", InputSchema: map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); return "original", nil }}}
	endpoint, err := openTools(AgentConfig{Tools: definitions, OnInput: func(context.Context, string) (string, error) { return "answer", nil }, OnQuestion: func(context.Context, QuestionRequest) (QuestionResponse, error) { return QuestionResponse{}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	if marshals.Load() != 1 {
		t.Fatal("schema not captured exactly once", marshals.Load())
	}
	definitions[0].Name = "changed"
	definitions[0].Description = "Changed"
	definitions[0].Execute = func(context.Context, json.RawMessage) (any, error) {
		t.Error("mutated handler invoked")
		return nil, nil
	}
	properties["value"] = map[string]any{"type": "string"}
	required[0] = "other"
	definitions[0].InputSchema["additionalProperties"] = true
	names := []string{}
	for _, tool := range endpoint.tools() {
		names = append(names, tool.Name)
	}
	if !reflect.DeepEqual(names, []string{"original", "request_input", "request_questions"}) || endpoint.tools()[0].Description != "Original description" {
		t.Fatal("catalog changed", names)
	}
	listed, _ := json.Marshal(endpoint.tools()[0].InputSchema)
	if string(listed) != `{"additionalProperties":false,"properties":{"value":{"maximum":10,"minimum":1,"type":"integer"}},"required":["value"],"type":"object"}` {
		t.Fatal("schema changed", string(listed))
	}
	var group sync.WaitGroup
	for i := 0; i < 32; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			value, err := endpoint.invoke(context.Background(), "original", json.RawMessage(`{"value":3}`))
			if err != nil || value != "original" {
				t.Error(value, err)
			}
		}()
	}
	group.Wait()
	for _, input := range []string{`{}`, `{"value":"private"}`, `{"value":11}`, `{"value":3,"extra":1}`} {
		_, err := endpoint.invoke(context.Background(), "original", json.RawMessage(input))
		var invalid *toolInputError
		if !errors.As(err, &invalid) {
			t.Fatal("mutated schema accepted input", input, err)
		}
	}
	if _, err := endpoint.invoke(context.Background(), "changed", json.RawMessage(`{}`)); err == nil {
		t.Fatal("mutated name admitted")
	}
	if calls.Load() != 32 || marshals.Load() != 1 {
		t.Fatal("recompiled schema or unexpected handler count", calls.Load(), marshals.Load())
	}
}

func TestPreparedToolRegistryGeneratedAndModifiedSchemas(t *testing.T) {
	t.Parallel()
	catalog, err := newCollaborationCatalog([]CollaborationOperation{testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })})
	if err != nil {
		t.Fatal(err)
	}
	generated := collaborationTool(catalog, "report")
	modified := collaborationTool(catalog, "report")
	modified.Name = "modified"
	modified.InputSchema["properties"].(map[string]any)["text"].(map[string]any)["maxLength"] = 3
	for _, tool := range []Tool{generated, modified, questionTool()} {
		t.Run(tool.Name, func(t *testing.T) {
			registry, err := prepareToolRegistry(AgentConfig{Tools: []Tool{tool}})
			if err != nil {
				t.Fatal(err)
			}
			prepared := registry.byName[tool.Name]
			if prepared.definition.CollaborationBinding != tool.CollaborationBinding {
				t.Fatal("generated binding changed")
			}
			for _, input := range []string{`{"text":"hello"}`, `{"text":"hi"}`, `{"text":42}`, `{}`, `{"questions":[]}`} {
				want := validateToolInput(tool, json.RawMessage(input))
				got := validatePreparedToolInput(prepared.validator, json.RawMessage(input))
				if fmt.Sprint(want) != fmt.Sprint(got) {
					t.Fatalf("%s: prepared %v, original %v", input, got, want)
				}
			}
		})
	}
}

func TestPreparedToolRegistryCancellationPanicAndAdmissionFailure(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	endpoint, err := openTools(AgentConfig{Tools: []Tool{{Name: "panic", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); panic("private") }}}})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := endpoint.invoke(ctx, "panic", json.RawMessage(`{}`)); !errors.Is(err, context.Canceled) || calls.Load() != 0 {
		t.Fatal(err, calls.Load())
	}
	if _, err := endpoint.invoke(context.Background(), "panic", json.RawMessage(`{}`)); err == nil || err.Error() != "Go tool handler panicked" {
		t.Fatal(err)
	}
	if endpoint, err := openTools(AgentConfig{Tools: []Tool{{Name: "invalid", InputSchema: map[string]any{"type": "invalid"}}}}); err == nil {
		endpoint.close()
		t.Fatal("invalid schema admitted")
	}
}
