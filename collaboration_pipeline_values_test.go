package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func pipelineValuesFixture(t *testing.T, root, input PipelineValueContract) *CompiledPipelineGraph {
	t.Helper()
	g, err := CompilePipelineGraph(PipelineGraph{Input: root, Stages: []PipelineStage{{
		ID: "target", Participant: "worker", Responsibility: "consume typed input",
		Input: PipelineInputTransform{Mode: PipelineTransform, IncludeRoot: true, Output: input,
			Apply: func(context.Context, PipelineTransformInput) (PipelineValue, error) {
				panic("value helper invoked a host callback")
			}},
		Output: PipelineValueContract{Kind: PipelineText, MaxBytes: 8},
		Branch: PipelineBranchPolicy{Mode: PipelineBranchTerminal},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestPipelineValuesTextBoundaries(t *testing.T) {
	t.Parallel()

	for _, allowEmpty := range []bool{false, true} {
		contract := PipelineValueContract{Kind: PipelineText, MaxBytes: 4, AllowEmpty: allowEmpty}
		g := pipelineValuesFixture(t, contract, contract)
		for _, tc := range []struct {
			name  string
			value PipelineValue
			valid bool
		}{
			{"exact bytes", PipelineValue{Kind: PipelineText, Text: "abcd"}, true},
			{"unicode exact bytes", PipelineValue{Kind: PipelineText, Text: "éé"}, true},
			{"over bytes", PipelineValue{Kind: PipelineText, Text: "abcde"}, false},
			{"unicode over bytes", PipelineValue{Kind: PipelineText, Text: "ééa"}, false},
			{"invalid utf8", PipelineValue{Kind: PipelineText, Text: string([]byte{0xff})}, false},
			{"empty", PipelineValue{Kind: PipelineText}, allowEmpty},
			{"blank", PipelineValue{Kind: PipelineText, Text: " \t\n"}, allowEmpty},
			{"unicode blank", PipelineValue{Kind: PipelineText, Text: "\u2003"}, allowEmpty},
			{"control text", PipelineValue{Kind: PipelineText, Text: "\x00"}, true},
			{"json stays text", PipelineValue{Kind: PipelineText, Text: "null"}, true},
			{"mixed payload", PipelineValue{Kind: PipelineText, Text: "ok", Structured: json.RawMessage(`{}`)}, false},
			{"wrong kind", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`null`)}, false},
			{"absent kind", PipelineValue{Text: "ok"}, false},
			{"unknown kind", PipelineValue{Kind: "other", Text: "ok"}, false},
		} {
			t.Run(fmt.Sprint(allowEmpty, "/", tc.name), func(t *testing.T) {
				t.Parallel()

				for _, validate := range []func(PipelineValue) (PipelineValue, error){
					func(v PipelineValue) (PipelineValue, error) { return pipelineRootValue(g, v) },
					func(v PipelineValue) (PipelineValue, error) { return pipelineStageInputValue(g, 0, v) },
				} {
					got, err := validate(tc.value)
					if tc.valid {
						if err != nil || got.Kind != PipelineText || got.Text != tc.value.Text || got.Structured != nil {
							t.Fatalf("valid text: %#v, %v", got, err)
						}
					} else if !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) {
						t.Fatalf("invalid text returned data: %#v, %v", got, err)
					}
				}
			})
		}
	}
}

func TestPipelineValuesStructuredValidation(t *testing.T) {
	t.Parallel()

	contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 128, Schema: map[string]any{
		"type": "object", "required": []string{"n"}, "additionalProperties": false,
		"properties": map[string]any{"n": map[string]any{"$ref": "#/$defs/precise"}},
		"$defs":      map[string]any{"precise": map[string]any{"type": "integer", "minimum": json.Number("9007199254740993")}},
	}}
	g := pipelineValuesFixture(t, contract, contract)
	if _, err := pipelineRootValue(g, PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}); !errors.Is(err, ErrInvalidStructuredOutput) {
		t.Fatal("lost shared validator error identity", err)
	}
	for _, tc := range []struct {
		name  string
		value PipelineValue
		want  string
	}{
		{"precision", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(` { "n": 9007199254740993 } `)}, `{"n":9007199254740993}`},
		{"duplicate canonical last member", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":1,"n":9007199254740993}`)}, `{"n":9007199254740993}`},
		{"below precise minimum", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740992}`)}, ""},
		{"duplicate invalid last member", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993,"n":1}`)}, ""},
		{"missing field", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}, ""},
		{"additional field", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993,"private-secret":1}`)}, ""},
		{"wrong schema type", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":"private-secret"}`)}, ""},
		{"two documents", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993} {}`)}, ""},
		{"trailing garbage", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993}x`)}, ""},
		{"malformed", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":`)}, ""},
		{"empty", PipelineValue{Kind: PipelineStructured}, ""},
		{"whitespace only", PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(" \n\t")}, ""},
		{"text not structured", PipelineValue{Kind: PipelineText, Text: `{"n":9007199254740993}`}, ""},
		{"no text fallback", PipelineValue{Kind: PipelineStructured, Text: `{"n":9007199254740993}`}, ""},
		{"mixed", PipelineValue{Kind: PipelineStructured, Text: "private-secret", Structured: json.RawMessage(`{"n":9007199254740993}`)}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			for _, validate := range []func(PipelineValue) (PipelineValue, error){
				func(v PipelineValue) (PipelineValue, error) { return pipelineRootValue(g, v) },
				func(v PipelineValue) (PipelineValue, error) { return pipelineStageInputValue(g, 0, v) },
			} {
				got, err := validate(tc.value)
				if tc.want != "" {
					if err != nil || string(got.Structured) != tc.want || got.Text != "" || got.Kind != PipelineStructured {
						t.Fatalf("canonical result: %#v, %v", got, err)
					}
				} else if !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) || strings.Contains(err.Error(), "private-secret") {
					t.Fatalf("invalid structured result: %#v, %v", got, err)
				}
			}
		})
	}
}

func TestPipelineValuesStructuredByteAndKindBoundaries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, raw, want string
		max             int
	}{
		{"exact", `{"x":1}`, `{"x":1}`, 7},
		{"over raw", ` {"x":1}`, "", 7},
		{"over canonical", `"<"`, "", 3},
		{"exact canonical expansion", `"<"`, `"\u003c"`, 8},
		{"null is a document", `null`, `null`, 4},
		{"number precision", `123456789012345678901234567890`, `123456789012345678901234567890`, 30},
		{"array", `[true,null,"é"]`, `[true,null,"é"]`, 32},
		{"invalid raw utf8", string([]byte{'"', 0xff, '"'}), "", 16},
		{"non JSON number", `NaN`, "", 16},
		{"oversize whitespace", strings.Repeat(" ", 17) + `null`, "", 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: tc.max, Schema: map[string]any{}}
			g := pipelineValuesFixture(t, contract, contract)
			got, err := pipelineRootValue(g, PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(tc.raw)})
			if tc.want != "" {
				if err != nil || string(got.Structured) != tc.want {
					t.Fatalf("got %#v, %v", got, err)
				}
			} else if !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) {
				t.Fatalf("got %#v, %v", got, err)
			}
		})
	}
	text := PipelineValueContract{Kind: PipelineText, MaxBytes: 128}
	structured := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 128, Schema: map[string]any{}}
	g := pipelineValuesFixture(t, text, structured)
	if _, err := pipelineRootValue(g, PipelineValue{Kind: PipelineText, Text: "root"}); err != nil {
		t.Fatal(err)
	}
	// Target native output is text, but the transform's promised input is JSON.
	if _, err := pipelineStageInputValue(g, 0, PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := pipelineStageInputValue(g, 0, PipelineValue{Kind: PipelineText, Text: "root"}); !errors.Is(err, errPipelineValue) {
		t.Fatal("used target output or root contract", err)
	}
}

func TestPipelineValuesEnvelopeExactLimits(t *testing.T) {
	t.Parallel()

	var controls strings.Builder
	for b := byte(0); b < 0x80; b++ {
		controls.WriteByte(b)
	}
	for _, text := range []string{"", "plain", `{"json":"still text"}`, "é😀\u2028\u2029<>&\"\\\n", controls.String()} {
		contract := PipelineValueContract{Kind: PipelineText, MaxBytes: 1024, AllowEmpty: true}
		g := pipelineValuesFixture(t, contract, contract)
		quoted, err := json.Marshal(text)
		if err != nil {
			t.Fatal(err)
		}
		want := `{"kind":"text","text":` + string(quoted) + `}`
		for _, limit := range []int{0, -1, -int(^uint(0)>>1) - 1, len(want) - 1, len(want), len(want) + 1, int(^uint(0) >> 1)} {
			got, err := pipelineEncodeInputValue(g, 0, PipelineValue{Kind: PipelineText, Text: text}, limit)
			if limit < len(want) {
				if got != nil || !errors.Is(err, errPipelineValue) {
					t.Fatalf("encoded past cap %d: %q, %v", limit, got, err)
				}
			} else if err != nil || string(got) != want || !json.Valid(got) {
				t.Fatalf("limit %d: %q, %v", limit, got, err)
			}
		}
		if !pipelineJSONStringFits(text, len(quoted)) || pipelineJSONStringFits(text, len(quoted)-1) {
			t.Fatal("string escaping bound disagrees with encoding/json")
		}
	}
	contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 128, Schema: map[string]any{}}
	g := pipelineValuesFixture(t, contract, contract)
	raw := PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(` { "z": "<", "n": 9007199254740993 } `)}
	want := `{"kind":"structured","structured":{"n":9007199254740993,"z":"\u003c"}}`
	for _, limit := range []int{1, len(want) - 1, len(want), int(^uint(0) >> 1)} {
		got, err := pipelineEncodeInputValue(g, 0, raw, limit)
		if limit < len(want) {
			if got != nil || !errors.Is(err, errPipelineValue) {
				t.Fatalf("structured encoded past cap: %q, %v", got, err)
			}
		} else if err != nil || string(got) != want || !json.Valid(got) {
			t.Fatalf("structured envelope: %q, %v", got, err)
		}
	}
}

func TestPipelineValuesInvalidCompiledBoundaries(t *testing.T) {
	t.Parallel()

	contract := PipelineValueContract{Kind: PipelineText, MaxBytes: 16}
	g := pipelineValuesFixture(t, contract, contract)
	value := PipelineValue{Kind: PipelineText, Text: "ok"}
	for _, graph := range []*CompiledPipelineGraph{nil, {}} {
		if got, err := pipelineRootValue(graph, value); !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) {
			t.Fatal(got, err)
		}
	}
	for _, graph := range []*CompiledPipelineGraph{nil, g} {
		for _, stage := range []int{-1, 1, int(^uint(0) >> 1)} {
			if got, err := pipelineStageInputValue(graph, stage, value); !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) {
				t.Fatal(got, err)
			}
			if got, err := pipelineEncodeInputValue(graph, stage, value, 128); got != nil || !errors.Is(err, errPipelineValue) {
				t.Fatal(got, err)
			}
		}
	}
	if got, err := pipelineValidatedValue(PipelineValueContract{Kind: PipelineStructured, MaxBytes: 16}, nil, PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}); !errors.Is(err, errPipelineValue) || !reflect.DeepEqual(got, PipelineValue{}) {
		t.Fatal("missing compiled validator", got, err)
	}
	if got, err := pipelineEncodeInputValue(g, 0, PipelineValue{Kind: PipelineText, Text: string([]byte{0xff})}, 128); got != nil || !errors.Is(err, errPipelineValue) {
		t.Fatal("encoded invalid value", got, err)
	}
}

func TestPipelineValuesCopyIsolationAndConcurrentReads(t *testing.T) {
	t.Parallel()

	contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 128, Schema: map[string]any{}}
	g := pipelineValuesFixture(t, contract, contract)
	input := PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993}`)}
	first, err := pipelineRootValue(g, input)
	if err != nil {
		t.Fatal(err)
	}
	input.Structured[2] = 'x'
	if string(first.Structured) != `{"n":9007199254740993}` {
		t.Fatal("borrowed input storage")
	}
	immutable := PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{"n":9007199254740993}`)}
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for attempt := 0; attempt < 32; attempt++ {
				copy, err := pipelineStageInputValue(g, 0, immutable)
				if err != nil || string(copy.Structured) != string(immutable.Structured) {
					t.Errorf("concurrent value copy: %#v, %v", copy, err)
					return
				}
				encoded, err := pipelineEncodeInputValue(g, 0, copy, 128)
				if err != nil || string(encoded) != `{"kind":"structured","structured":{"n":9007199254740993}}` {
					t.Errorf("concurrent envelope: %q, %v", encoded, err)
					return
				}
				copy.Structured[0] = '['
				encoded[0] = '['
			}
		}()
	}
	joined := make(chan struct{})
	go func() { workers.Wait(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent value copies did not finish")
	}
	if string(first.Structured) != string(immutable.Structured) || string(immutable.Structured) != `{"n":9007199254740993}` {
		t.Fatal("returned copies mutated shared input")
	}
}
