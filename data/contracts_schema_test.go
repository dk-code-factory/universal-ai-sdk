package data

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestJSONContractSchemaBoundaries(t *testing.T) {
	t.Parallel()
	document := map[string]any{
		"$defs": map[string]any{"count": map[string]any{"type": "integer", "minimum": json.Number("9007199254740993")}},
		"$ref":  "#/$defs/count",
	}
	contract, err := JSONContract[int64]("count/v1", document, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Both the original map and a returned schema belong to their callers.
	document["$defs"].(map[string]any)["count"].(map[string]any)["minimum"] = 0
	copy := contract.Schema()
	copy["$defs"].(map[string]any)["count"].(map[string]any)["minimum"] = 0
	bound := contract.Schema()["$defs"].(map[string]any)["count"].(map[string]any)["minimum"]
	if bound != json.Number("9007199254740993") {
		t.Fatal("contract schema ownership or precision changed", bound)
	}
	if _, err := contract.Encode(9007199254740993); err != nil {
		t.Fatal(err)
	}
	if _, err := contract.Decode(json.RawMessage(`9007199254740992`)); !errors.Is(err, ErrInvalidRecord) {
		t.Fatal("rounded schema bound accepted", err)
	}
	bundled, err := JSONContract[int]("count/v1", map[string]any{"$ref": "http://json-schema.org/draft-07/schema#/definitions/nonNegativeInteger"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bundled.Encode(-1); !errors.Is(err, ErrInvalidRecord) {
		t.Fatal(err)
	}
	for _, schema := range []map[string]any{
		nil,
		{"$ref": "https://example.invalid/private-schema"},
		{"$ref": "#/$defs/missing"},
		{"type": "private-schema"},
		{"multipleOf": json.Number("1e9999999999")},
		{"const": contractSchemaPanic{}},
	} {
		_, err := JSONContract[int]("count/v1", schema, nil)
		if !errors.Is(err, ErrInvalidConfig) || strings.Contains(err.Error(), "private-schema") {
			t.Fatal("schema error was not recovered and redacted", err)
		}
	}
}

type contractSchemaPanic struct{}

func (contractSchemaPanic) MarshalJSON() ([]byte, error) { panic("private-schema") }
