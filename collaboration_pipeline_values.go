package agents

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

var errPipelineValue = errors.New("invalid pipeline value")

// These helpers only copy and validate data against an immutable compiled
// contract. Callers must not mutate a supplied byte slice until the call returns.
// Validation grants no stage acceptance, source settlement or execution authority.
func pipelineRootValue(g *CompiledPipelineGraph, value PipelineValue) (PipelineValue, error) {
	if g == nil {
		return PipelineValue{}, errPipelineValue
	}
	return pipelineValidatedValue(g.graph.Input, g.root, value)
}

// A produced transform value uses the target's input contract, not its native
// output contract. The eventual C3 owner must separately claim/commit the attempt.
func pipelineStageInputValue(g *CompiledPipelineGraph, stage int, value PipelineValue) (PipelineValue, error) {
	if g == nil || stage < 0 || stage >= len(g.graph.Stages) || stage >= len(g.inputs) {
		return PipelineValue{}, errPipelineValue
	}
	return pipelineValidatedValue(g.graph.Stages[stage].Input.Output, g.inputs[stage], value)
}

// contract and validator must be the matching pair retained by compilation.
// No schema map or arbitrary host serializer is evaluated at this boundary.
func pipelineValidatedValue(contract PipelineValueContract, validator *outputValidator, value PipelineValue) (PipelineValue, error) {
	if contract.MaxBytes <= 0 || value.Kind != contract.Kind {
		return PipelineValue{}, errPipelineValue
	}
	switch contract.Kind {
	case PipelineText:
		if validator != nil || len(value.Structured) != 0 || len(value.Text) > contract.MaxBytes || !utf8.ValidString(value.Text) || (!contract.AllowEmpty && strings.TrimSpace(value.Text) == "") {
			return PipelineValue{}, errPipelineValue
		}
		return PipelineValue{Kind: PipelineText, Text: strings.Clone(value.Text)}, nil
	case PipelineStructured:
		if validator == nil || value.Text != "" || len(value.Structured) == 0 || len(value.Structured) > contract.MaxBytes || !utf8.Valid(value.Structured) {
			return PipelineValue{}, errPipelineValue
		}
		// The same local validator enforces a single JSON document, schema and
		// exact-number canonicalization. Never attempt to parse value.Text.
		data, err := validator.validate(append(json.RawMessage(nil), value.Structured...))
		if err != nil {
			return PipelineValue{}, fmt.Errorf("%w: %w", errPipelineValue, err)
		}
		// Canonical JSON may grow, for example through HTML-sensitive escaping.
		// Both supplied and canonical documents must fit the value byte contract.
		if len(data) > contract.MaxBytes {
			return PipelineValue{}, errPipelineValue
		}
		return PipelineValue{Kind: PipelineStructured, Structured: data}, nil
	default:
		return PipelineValue{}, errPipelineValue
	}
}

// pipelineEncodeInputValue returns one explicit JSON input envelope. It is data
// for a future common native intent, not a provider Structured response. The byte
// limit includes every envelope/escaping byte and is checked before allocation of
// the encoded envelope. Only concrete strings and validated JSON are encoded.
func pipelineEncodeInputValue(g *CompiledPipelineGraph, stage int, value PipelineValue, maxEncoded int) ([]byte, error) {
	if maxEncoded <= 0 {
		return nil, errPipelineValue
	}
	value, err := pipelineStageInputValue(g, stage, value)
	if err != nil {
		return nil, err
	}
	var prefix string
	var payload []byte
	if value.Kind == PipelineText {
		prefix = `{"kind":"text","text":`
		if maxEncoded <= len(prefix) || !pipelineJSONStringFits(value.Text, maxEncoded-len(prefix)-1) {
			return nil, errPipelineValue
		}
		// A concrete valid UTF-8 string cannot return a marshal error.
		payload, err = json.Marshal(value.Text)
		if err != nil {
			return nil, errPipelineValue
		}
	} else {
		prefix = `{"kind":"structured","structured":`
		payload = value.Structured
	}
	if maxEncoded <= len(prefix) || len(payload) > maxEncoded-len(prefix)-1 {
		return nil, errPipelineValue
	}
	encoded := make([]byte, 0, len(prefix)+len(payload)+1)
	encoded = append(encoded, prefix...)
	encoded = append(encoded, payload...)
	return append(encoded, '}'), nil
}

// Count encoding/json's default string escaping without allocating the escaped
// string. Subtraction keeps even a maximum-int caller bound free of overflow.
// The caller has already checked UTF-8; multibyte runes otherwise retain bytes.
func pipelineJSONStringFits(text string, remaining int) bool {
	if remaining < 2 {
		return false
	}
	remaining -= 2 // quotes
	for i := 0; i < len(text); i++ {
		n := 1
		switch c := text[i]; {
		case c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t':
			n = 2
		case c < 0x20 || c == '<' || c == '>' || c == '&':
			n = 6
		case c == 0xe2 && len(text)-i >= 3 && text[i+1] == 0x80 && (text[i+2] == 0xa8 || text[i+2] == 0xa9):
			n = 6
			i += 2
		}
		if n > remaining {
			return false
		}
		remaining -= n
	}
	return true
}
