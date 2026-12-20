package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

// Compare the previous compile-per-call path with prepared invocation, including
// name lookup and handler dispatch. Catalog size exposes accidental linear scans.
func BenchmarkToolInvocation(b *testing.B) {
	for _, size := range []int{1, 64, 256} {
		b.Run(fmt.Sprintf("catalog_%d", size), func(b *testing.B) {
			tools := make([]Tool, size)
			for i := range tools {
				tools[i] = Tool{Name: fmt.Sprintf("tool_%d", i), InputSchema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "integer", "minimum": 1, "maximum": 10}}, "required": []string{"value"}, "additionalProperties": false}, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}
			}
			endpoint, err := openTools(AgentConfig{Tools: tools})
			if err != nil {
				b.Fatal(err)
			}
			defer endpoint.close()
			tool := tools[size-1]
			input := json.RawMessage(`{"value":5}`)
			ctx := context.Background()
			b.Run("prepared", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if _, err := endpoint.invoke(ctx, tool.Name, input); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("compile_per_call", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if err := validateToolInput(tool, input); err != nil {
						b.Fatal(err)
					}
					if _, err := tool.Execute(ctx, input); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
