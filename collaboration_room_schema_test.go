package agents

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestRoomSchemaEquality(t *testing.T) {
	t.Parallel()
	values := []any{
		nil, false, true, "", "object", float64(0), float64(1), 1,
		map[string]any(nil), map[string]any{}, []any(nil), []any{},
		map[string]any{"a": nil}, map[string]any{"b": nil},
		map[string]any{"a": false}, map[string]any{"a": float64(0)},
		[]any{"a", "b"}, []any{"b", "a"}, []string{"a", "b"},
		map[string]any{"properties": map[string]any{"enum": []any{"a", float64(1), nil}}},
	}
	for _, a := range values {
		for _, b := range values {
			if got, want := roomSchemaEqual(a, b), reflect.DeepEqual(a, b); got != want {
				t.Fatalf("equality of %#v and %#v: got %v, want %v", a, b, got, want)
			}
		}
	}
	for _, op := range ConnectionOperations() {
		a, b := clone(op.InputSchema), clone(op.InputSchema)
		if !roomSchemaEqual(a, b) {
			t.Fatalf("independent %s schema copies differ", op.Name)
		}
		b["properties"].(map[string]any)["additional_test_property"] = map[string]any{"type": "boolean"}
		if roomSchemaEqual(a, b) {
			t.Fatalf("nested %s schema change was ignored", op.Name)
		}
	}
}

func FuzzRoomSchemaEquality(f *testing.F) {
	f.Add([]byte(`null`), []byte(`false`))
	f.Add([]byte(`{"a":1,"b":[true,null]}`), []byte(`{"b":[true,null],"a":1}`))
	f.Add([]byte(`{"properties":{"a":{"type":"string"}}}`), []byte(`{"properties":{"a":{"type":"boolean"}}}`))
	f.Fuzz(func(t *testing.T, left, right []byte) {
		var a, b any
		if json.Unmarshal(left, &a) != nil || json.Unmarshal(right, &b) != nil {
			return
		}
		if got, want := roomSchemaEqual(a, b), reflect.DeepEqual(a, b); got != want {
			t.Fatalf("equality of %s and %s: got %v, want %v", left, right, got, want)
		}
	})
}
