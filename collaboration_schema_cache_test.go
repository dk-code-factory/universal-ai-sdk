package agents

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestProtocolSchemaCompilationValidation(t *testing.T) {
	t.Parallel()
	canonical := CollaborationPeerOperation()
	modified := CollaborationPeerOperation()
	modified.InputSchema["properties"].(map[string]any)["action"] = map[string]any{"const": "custom"}
	custom := canonical
	custom.protocolExecute = 0
	renamed := canonical
	renamed.Name = "custom"
	remote := canonical
	remote.InputSchema = map[string]any{"type": "object", "$ref": "https://example.invalid/schema"}
	invalid := canonical
	invalid.InputSchema = map[string]any{"type": "invalid"}
	unsupported := canonical
	unsupported.InputSchema = map[string]any{"type": "object", "unsupported": make(chan int)}
	for _, op := range []CollaborationOperation{canonical, modified, custom, renamed, remote, invalid, unsupported} {
		got, err := compileCollaborationSchema(op)
		want, referenceErr := compileTool(Tool{InputSchema: op.InputSchema})
		if (err == nil) != (referenceErr == nil) {
			t.Fatalf("%s compilation: got %v, want %v", op.Name, err, referenceErr)
		}
		if err != nil {
			continue
		}
		for _, value := range []any{
			map[string]any{"action": "receive"},
			map[string]any{"action": "custom"},
			map[string]any{"action": 2},
			map[string]any{"action": "receive", "extra": true},
		} {
			gotErr, wantErr := got.Validate(value), want.Validate(value)
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("%s validation of %#v: got %v, want %v", op.Name, value, gotErr, wantErr)
			}
		}
	}
	if _, err := compileCollaborationSchema(remote); err == nil || !strings.Contains(err.Error(), "tool schemas must use local references") {
		t.Fatalf("remote schema did not fail through the local-only loader: %v", err)
	}
}

type schemaMarshalCounter struct{ calls *int }

func (c schemaMarshalCounter) MarshalJSON() ([]byte, error) {
	(*c.calls)++
	return json.Marshal("custom comment")
}

func TestProtocolSchemaCompilationMarshalsOnce(t *testing.T) {
	t.Parallel()
	op := CollaborationPeerOperation()
	calls := 0
	op.InputSchema["$comment"] = schemaMarshalCounter{&calls}
	if _, err := compileCollaborationSchema(op); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("custom schema marshaled %d times, want 1", calls)
	}
}

func TestProtocolSchemaCompilationConcurrent(t *testing.T) {
	t.Parallel()
	op := CollaborationPeerOperation()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				schema, err := compileCollaborationSchema(op)
				if err != nil {
					t.Error(err)
					return
				}
				if err := schema.Validate(map[string]any{"action": "receive"}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
