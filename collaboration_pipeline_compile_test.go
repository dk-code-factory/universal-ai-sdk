package agents

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func pipelineCompilerFixture() PipelineGraph {
	text := PipelineValueContract{Kind: PipelineText, MaxBytes: 256}
	identity := func(root bool, edge string) PipelineInputTransform {
		t := PipelineInputTransform{Mode: PipelineIdentity, IncludeRoot: root, Output: text}
		if !root {
			t.Sources = []PipelineTransformSource{{EdgeID: edge, Kind: PipelineText}}
		}
		return t
	}
	return PipelineGraph{Input: text, Stages: []PipelineStage{
		{ID: "join", Participant: "shared", Responsibility: "join ordered evidence", Dependencies: []string{"right-join", "left-join"},
			Input: PipelineInputTransform{Mode: PipelineTransform, Sources: []PipelineTransformSource{{"right-join", PipelineText}, {"left-join", PipelineText}}, Output: text,
				Apply: func(context.Context, PipelineTransformInput) (PipelineValue, error) {
					panic("compiler executed transform")
				}},
			Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchTerminal}, Join: &PipelineJoinPolicy{Mode: PipelineAllSuccessful, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineWaitDeadline}},
		{ID: "left", Participant: "shared", Responsibility: "left branch", Dependencies: []string{"root-left"}, Input: identity(false, "root-left"), Output: text,
			Branch: PipelineBranchPolicy{Mode: PipelineBranchAll}, Join: &PipelineJoinPolicy{Mode: PipelineAllSuccessful, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineCancelStage}},
		{ID: "root", Participant: "root", Responsibility: "root stage", Input: identity(true, ""), Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchAll}},
		{ID: "right", Participant: "right", Responsibility: "right branch", Dependencies: []string{"root-right"}, Input: identity(false, "root-right"), Output: text,
			Branch: PipelineBranchPolicy{Mode: PipelineBranchAll}, Join: &PipelineJoinPolicy{Mode: PipelineAllSuccessful, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineCancelWork}},
		{ID: "spare", Participant: "shared", Responsibility: "independent root", Input: identity(true, ""), Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchTerminal}},
	}, Edges: []PipelineEdge{
		{"left-join", "left", "join", PipelineText, PipelineEdgeSuccess},
		{"root-right", "root", "right", PipelineText, PipelineEdgeSuccess},
		{"root-left", "root", "left", PipelineText, PipelineEdgeSuccess},
		{"right-join", "right", "join", PipelineText, PipelineEdgeSuccess},
	}}
}

func TestPipelineCompileOrderingAndCopies(t *testing.T) {
	t.Parallel()

	input := pipelineCompilerFixture()
	compiled, err := CompilePipelineGraph(input)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"root", "left", "right", "join", "spare"}
	if got := compiled.StageOrder(); !reflect.DeepEqual(got, want) {
		t.Fatalf("stage order=%v, want %v", got, want)
	}
	if !reflect.DeepEqual(compiled.incoming[0], []int{3, 0}) {
		t.Fatal("dependency evidence lost declared order", compiled.incoming[0])
	}
	if got := compiled.RecordCapacity(); got != 94 {
		t.Fatal("record capacity", got)
	}
	input.Stages[0].Dependencies[0] = "mutated"
	input.Stages[0].Input.Sources[0].Kind = PipelineStructured
	input.Stages[0].Join.Unselected = PipelineUnselectedInclude
	input.Edges[0].From = "mutated"
	copy := compiled.Graph()
	if copy.Stages[0].Dependencies[0] != "right-join" || copy.Stages[0].Input.Sources[0].Kind != PipelineText || copy.Stages[0].Join.Unselected != PipelineUnselectedExclude || copy.Edges[0].From != "left" {
		t.Fatal("input mutation changed compiled graph")
	}
	copy.Stages[0].Dependencies[0] = "mutated again"
	copy.Stages[0].Input.Sources[0].EdgeID = "mutated again"
	copy.Stages[0].Join.Required = []string{"mutated again"}
	copy.Edges[0].From = "mutated again"
	order := compiled.StageOrder()
	order[0] = "mutated"
	if got := compiled.StageOrder(); !reflect.DeepEqual(got, want) || compiled.Graph().Stages[0].Dependencies[0] != "right-join" || compiled.Graph().Edges[0].From != "left" {
		t.Fatal("returned copy changed compiled declarations", got)
	}
}

func TestPipelineCompileInvalidDeclarations(t *testing.T) {
	t.Parallel()

	maxInt := int(^uint(0) >> 1)
	tests := []struct {
		name string
		edit func(*PipelineGraph)
	}{
		{"no stages", func(g *PipelineGraph) { g.Stages = nil }},
		{"empty ID", func(g *PipelineGraph) { g.Stages[4].ID = "" }},
		{"duplicate ID", func(g *PipelineGraph) { g.Stages[4].ID = "root" }},
		{"invalid ID encoding", func(g *PipelineGraph) { g.Stages[4].ID = string([]byte{255}) }},
		{"long ID", func(g *PipelineGraph) { g.Stages[4].ID = strings.Repeat("x", 257) }},
		{"empty alias", func(g *PipelineGraph) { g.Stages[4].Participant = " " }},
		{"invalid alias", func(g *PipelineGraph) { g.Stages[4].Participant = string([]byte{255}) }},
		{"long alias", func(g *PipelineGraph) { g.Stages[4].Participant = strings.Repeat("x", 257) }},
		{"empty responsibility", func(g *PipelineGraph) { g.Stages[4].Responsibility = " " }},
		{"long responsibility", func(g *PipelineGraph) { g.Limits.MaxResponsibilityBytes = 3 }},
		{"invalid responsibility", func(g *PipelineGraph) { g.Stages[4].Responsibility = string([]byte{255}) }},
		{"missing source", func(g *PipelineGraph) { g.Edges[0].From = "missing" }},
		{"missing target", func(g *PipelineGraph) { g.Edges[0].To = "missing" }},
		{"self edge", func(g *PipelineGraph) { g.Edges[0].To = "left" }},
		{"empty edge ID", func(g *PipelineGraph) { g.Edges[0].ID = "" }},
		{"duplicate edge ID", func(g *PipelineGraph) { g.Edges[1].ID = g.Edges[0].ID }},
		{"conflicting edge pair", func(g *PipelineGraph) {
			g.Edges = append(g.Edges, PipelineEdge{"different-ID", "left", "join", PipelineText, PipelineEdgeFailure})
		}},
		{"unknown edge kind", func(g *PipelineGraph) { g.Edges[0].Kind = "other" }},
		{"mismatched edge kind", func(g *PipelineGraph) { g.Edges[0].Kind = PipelineStructured }},
		{"empty condition", func(g *PipelineGraph) { g.Edges[0].Condition = 0 }},
		{"unknown condition", func(g *PipelineGraph) { g.Edges[0].Condition = 128 }},
		{"undeclared incoming edge", func(g *PipelineGraph) { g.Stages[0].Dependencies = g.Stages[0].Dependencies[:1] }},
		{"duplicate dependency", func(g *PipelineGraph) { g.Stages[0].Dependencies[1] = g.Stages[0].Dependencies[0] }},
		{"missing dependency", func(g *PipelineGraph) { g.Stages[0].Dependencies[0] = "absent" }},
		{"foreign dependency", func(g *PipelineGraph) { g.Stages[0].Dependencies[0] = "root-left" }},
		{"missing transform", func(g *PipelineGraph) { g.Stages[4].Input = PipelineInputTransform{} }},
		{"nil transform", func(g *PipelineGraph) { g.Stages[0].Input.Apply = nil }},
		{"unknown transform", func(g *PipelineGraph) { g.Stages[0].Input.Mode = "unknown" }},
		{"oversized mode", func(g *PipelineGraph) { g.Stages[0].Input.Mode = PipelineTransformMode(strings.Repeat("x", 1000)) }},
		{"implicit root transform", func(g *PipelineGraph) { g.Stages[4].Input.IncludeRoot = false }},
		{"root join", func(g *PipelineGraph) { g.Stages[4].Join = g.Stages[0].Join }},
		{"empty transform inputs", func(g *PipelineGraph) { g.Stages[0].Input.Sources = nil }},
		{"duplicate transform source", func(g *PipelineGraph) { g.Stages[0].Input.Sources[1] = g.Stages[0].Input.Sources[0] }},
		{"foreign transform source", func(g *PipelineGraph) { g.Stages[0].Input.Sources[0].EdgeID = "root-left" }},
		{"reverse transform source order", func(g *PipelineGraph) {
			g.Stages[0].Input.Sources[0], g.Stages[0].Input.Sources[1] = g.Stages[0].Input.Sources[1], g.Stages[0].Input.Sources[0]
		}},
		{"source kind mismatch", func(g *PipelineGraph) { g.Stages[0].Input.Sources[0].Kind = PipelineStructured }},
		{"identity callback", func(g *PipelineGraph) { g.Stages[4].Input.Apply = g.Stages[0].Input.Apply }},
		{"identity multiple sources", func(g *PipelineGraph) { g.Stages[1].Input.IncludeRoot = true }},
		{"identity different contract", func(g *PipelineGraph) { g.Stages[4].Input.Output.MaxBytes-- }},
		{"text schema", func(g *PipelineGraph) { g.Input.Schema = map[string]any{} }},
		{"unknown input kind", func(g *PipelineGraph) { g.Input.Kind = "other" }},
		{"zero input bytes", func(g *PipelineGraph) { g.Input.MaxBytes = 0 }},
		{"negative output bytes", func(g *PipelineGraph) { g.Stages[0].Output.MaxBytes = -1 }},
		{"oversized value", func(g *PipelineGraph) { g.Limits.MaxValueBytes = 128 }},
		{"unknown branch", func(g *PipelineGraph) { g.Stages[4].Branch.Mode = "other" }},
		{"root terminal with edges", func(g *PipelineGraph) { g.Stages[2].Branch.Mode = PipelineBranchTerminal }},
		{"leaf fanout", func(g *PipelineGraph) { g.Stages[4].Branch.Mode = PipelineBranchAll }},
		{"leaf selection", func(g *PipelineGraph) { g.Stages[4].Branch.Mode = PipelineBranchSelect }},
		{"selection fields on all", func(g *PipelineGraph) { g.Stages[2].Branch.MaxSelected = 1 }},
		{"missing join", func(g *PipelineGraph) { g.Stages[0].Join = nil }},
		{"unknown join", func(g *PipelineGraph) { g.Stages[0].Join.Mode = "other" }},
		{"implicit empty policy", func(g *PipelineGraph) { g.Stages[0].Join.Empty = "" }},
		{"unknown empty policy", func(g *PipelineGraph) { g.Stages[0].Join.Empty = "other" }},
		{"implicit unsatisfied", func(g *PipelineGraph) { g.Stages[0].Join.Unsatisfied = "" }},
		{"unknown failure", func(g *PipelineGraph) { g.Stages[0].Join.Failure = "other" }},
		{"unknown partial data", func(g *PipelineGraph) { g.Stages[0].Join.PartialData = "other" }},
		{"unknown unselected", func(g *PipelineGraph) { g.Stages[0].Join.Unselected = "other" }},
		{"skipped counted successful", func(g *PipelineGraph) { g.Stages[0].Join.Unselected = PipelineUnselectedInclude }},
		{"failed partial all successful", func(g *PipelineGraph) { g.Stages[0].Join.PartialData = PipelinePartialDataInclude }},
		{"failed edge all successful", func(g *PipelineGraph) { g.Edges[0].Condition = PipelineEdgeFailure }},
		{"partial threshold on all", func(g *PipelineGraph) { g.Stages[0].Join.MinimumSuccessful = 1 }},
		{"partial required set on all", func(g *PipelineGraph) { g.Stages[0].Join.Required = []string{"left-join"} }},
		{"unused policy on all", func(g *PipelineGraph) { g.Stages[0].Join.Unused = PipelineUnusedSettle }},
		{"negative capacity", func(g *PipelineGraph) { g.Limits.MaxStages = -1 }},
		{"stage count", func(g *PipelineGraph) { g.Limits.MaxStages = 4 }},
		{"edge count", func(g *PipelineGraph) { g.Limits.MaxEdges = 3 }},
		{"graph depth", func(g *PipelineGraph) { g.Limits.MaxDepth = 2 }},
		{"fanout", func(g *PipelineGraph) { g.Limits.MaxFanOut = 1 }},
		{"ID bound", func(g *PipelineGraph) { g.Limits.MaxIDBytes = 3 }},
		{"ID cannot widen owner syntax", func(g *PipelineGraph) { g.Limits.MaxIDBytes = 257 }},
		{"descriptor bytes", func(g *PipelineGraph) { g.Limits.MaxDescriptorBytes = 5 }},
		{"history", func(g *PipelineGraph) { g.Limits.MaxHistory = 93 }},
		{"workers exceed history", func(g *PipelineGraph) { g.Limits.MaxWorkers = 9000 }},
		{"negative timeout", func(g *PipelineGraph) { g.Limits.CallbackTimeout = -time.Second }},
		{"schema stack bound", func(g *PipelineGraph) { g.Limits.MaxSchemaDepth = 65 }},
		{"record multiplication overflow", func(g *PipelineGraph) { g.Limits.MaxAttempts = maxInt }},
		{"record node overflow", func(g *PipelineGraph) { g.Limits.MaxStages = maxInt }},
		{"record addition overflow", func(g *PipelineGraph) { g.Limits.MaxEdges = maxInt }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := pipelineCompilerFixture()
			tc.edit(&g)
			compiled, err := CompilePipelineGraph(g)
			if compiled != nil || !errors.Is(err, ErrPipelineGraph) {
				t.Fatalf("compiled=%v error=%v", compiled, err)
			}
		})
	}
}

func TestPipelineCompilePoliciesAndNoCallbacks(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	branch := func(context.Context, PipelineBranchInput) ([]string, error) { calls.Add(1); return nil, nil }
	join := func(context.Context, PipelineJoinInput) ([]string, error) { calls.Add(1); return nil, nil }
	transform := func(context.Context, PipelineTransformInput) (PipelineValue, error) {
		calls.Add(1)
		return PipelineValue{}, nil
	}
	for _, mode := range []PipelineJoinMode{PipelineAllSuccessful, PipelineAllSettled, PipelinePartial} {
		for _, unselected := range []PipelineUnselectedPolicy{PipelineUnselectedExclude, PipelineUnselectedUnsatisfied, PipelineUnselectedInclude} {
			for _, failure := range []PipelineFailurePolicy{PipelineFailureWait, PipelineFailureCancel} {
				for _, unused := range []PipelineUnusedBranchPolicy{PipelineUnusedCancel, PipelineUnusedSettle} {
					g := pipelineCompilerFixture()
					g.Stages[2].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyAllow, OnError: PipelineCancelWork, Select: branch}
					g.Stages[0].Input.Apply = transform
					p := g.Stages[0].Join
					p.Mode, p.Unselected, p.Failure = mode, unselected, failure
					if mode == PipelineAllSettled {
						p.PartialData = PipelinePartialDataInclude
						g.Edges[0].Condition, g.Edges[3].Condition = PipelineEdgeSettled, PipelineEdgeSettled
					}
					if mode == PipelinePartial {
						p.MinimumSuccessful, p.Unused, p.Select = 1, unused, join
					}
					compiled, err := CompilePipelineGraph(g)
					if unselected == PipelineUnselectedInclude && mode != PipelineAllSettled {
						if compiled != nil || !errors.Is(err, ErrPipelineGraph) {
							t.Fatal(mode, unselected, err)
						}
					} else if err != nil {
						t.Fatal(mode, unselected, failure, unused, err)
					}
				}
			}
		}
	}
	if calls.Load() != 0 {
		t.Fatal("compilation invoked host callbacks", calls.Load())
	}

	base := pipelineCompilerFixture()
	base.Stages[0].Join.Mode = PipelinePartial
	base.Stages[0].Join.Required = []string{"right-join"}
	base.Stages[0].Join.Select, base.Stages[0].Join.Unused = join, PipelineUnusedSettle
	compiled, err := CompilePipelineGraph(base)
	if err != nil {
		t.Fatal(err)
	}
	base.Stages[0].Join.Required[0] = "mutated"
	if compiled.Graph().Stages[0].Join.Required[0] != "right-join" {
		t.Fatal("required set alias")
	}
}

func TestPipelineCompileInvalidPolicies(t *testing.T) {
	t.Parallel()

	selectBranch := func(context.Context, PipelineBranchInput) ([]string, error) { panic("compiler executed branch") }
	selectJoin := func(context.Context, PipelineJoinInput) ([]string, error) { panic("compiler executed partial join") }
	for _, tc := range []struct {
		name string
		edit func(*PipelineGraph)
	}{
		{"nil branch selector", func(g *PipelineGraph) { g.Stages[2].Branch.Select = nil }},
		{"negative selected", func(g *PipelineGraph) { g.Stages[2].Branch.MaxSelected = -1 }},
		{"too many selected", func(g *PipelineGraph) { g.Stages[2].Branch.MaxSelected = 3 }},
		{"missing empty", func(g *PipelineGraph) { g.Stages[2].Branch.Empty = "" }},
		{"missing error policy", func(g *PipelineGraph) { g.Stages[2].Branch.OnError = "" }},
		{"nil partial selector", func(g *PipelineGraph) { g.Stages[0].Join.Select = nil }},
		{"no partial target", func(g *PipelineGraph) { g.Stages[0].Join.MinimumSuccessful = 0 }},
		{"negative threshold", func(g *PipelineGraph) { g.Stages[0].Join.MinimumSuccessful = -1 }},
		{"impossible threshold", func(g *PipelineGraph) { g.Stages[0].Join.MinimumSuccessful = 3 }},
		{"threshold and set", func(g *PipelineGraph) { g.Stages[0].Join.Required = []string{"left-join"} }},
		{"unknown unused", func(g *PipelineGraph) { g.Stages[0].Join.Unused = "other" }},
		{"empty partial success", func(g *PipelineGraph) { g.Stages[0].Join.Empty = PipelineEmptyAllow }},
		{"missing required edge", func(g *PipelineGraph) {
			g.Stages[0].Join.MinimumSuccessful = 0
			g.Stages[0].Join.Required = []string{"absent"}
		}},
		{"duplicate required", func(g *PipelineGraph) {
			g.Stages[0].Join.MinimumSuccessful = 0
			g.Stages[0].Join.Required = []string{"left-join", "left-join"}
		}},
		{"non-success required edge", func(g *PipelineGraph) {
			g.Stages[0].Join.MinimumSuccessful = 0
			g.Stages[0].Join.Required = []string{"left-join"}
			g.Edges[0].Condition = PipelineEdgeFailure
		}},
		{"not enough success-capable edges", func(g *PipelineGraph) {
			g.Stages[0].Join.MinimumSuccessful = 2
			g.Edges[0].Condition = PipelineEdgeCancellation
		}},
		{"all settled dropping errors", func(g *PipelineGraph) {
			g.Stages[0].Join.Mode = PipelineAllSettled
			g.Stages[0].Join.MinimumSuccessful = 0
			g.Stages[0].Join.Unused = ""
			g.Stages[0].Join.Select = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := pipelineCompilerFixture()
			g.Stages[2].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineWaitDeadline, Select: selectBranch}
			g.Stages[0].Join.Mode = PipelinePartial
			g.Stages[0].Join.MinimumSuccessful = 1
			g.Stages[0].Join.Unused, g.Stages[0].Join.Select = PipelineUnusedCancel, selectJoin
			tc.edit(&g)
			if compiled, err := CompilePipelineGraph(g); compiled != nil || !errors.Is(err, ErrPipelineGraph) {
				t.Fatal(compiled, err)
			}
		})
	}
}

func TestPipelineCompileCyclesAndUnselectedNodes(t *testing.T) {
	t.Parallel()

	for _, length := range []int{2, 3, 64} {
		g := PipelineGraph{Input: PipelineValueContract{Kind: PipelineText, MaxBytes: 16}}
		for i := 0; i < length; i++ {
			id := strings.Repeat("x", i+1)
			previous := strings.Repeat("x", (i+length-1)%length+1)
			edge := "e" + id
			g.Edges = append(g.Edges, PipelineEdge{edge, previous, id, PipelineText, PipelineEdgeSuccess})
			g.Stages = append(g.Stages, PipelineStage{ID: id, Participant: "shared", Responsibility: "cycle", Dependencies: []string{edge}, Input: PipelineInputTransform{Mode: PipelineIdentity, Sources: []PipelineTransformSource{{edge, PipelineText}}, Output: g.Input}, Output: g.Input, Branch: PipelineBranchPolicy{Mode: PipelineBranchAll}, Join: &PipelineJoinPolicy{Mode: PipelineAllSuccessful, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineWaitDeadline}})
		}
		if c, err := CompilePipelineGraph(g); c != nil || !errors.Is(err, ErrPipelineGraph) {
			t.Fatal(length, c, err)
		}
	}
	g := pipelineCompilerFixture()
	g.Stages[2].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyAllow, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { return []string{"root-left"}, nil }}
	// No selector is executed to prune its opposite route. Both its malformed
	// opposite route and an unrelated root must be checked at construction.
	g.Stages[3].Input.Mode = "malformed unselected stage"
	if c, err := CompilePipelineGraph(g); c != nil || !errors.Is(err, ErrPipelineGraph) {
		t.Fatal(c, err)
	}
	g = pipelineCompilerFixture()
	g.Stages[4].Output.Kind = PipelineStructured
	if c, err := CompilePipelineGraph(g); c != nil || !errors.Is(err, ErrPipelineGraph) {
		t.Fatal(c, err)
	}
}

func pipelineStructuredFixture(schema map[string]any) PipelineGraph {
	g := pipelineCompilerFixture()
	g.Input = PipelineValueContract{Kind: PipelineStructured, MaxBytes: 1024, Schema: schema}
	g.Stages[2].Input.Output = g.Input
	g.Stages[4].Input.Output = g.Input
	return g
}

type pipelineSchemaMarshaler struct{ calls *atomic.Int32 }

func (m pipelineSchemaMarshaler) MarshalJSON() ([]byte, error) {
	m.calls.Add(1)
	return []byte(`"string"`), nil
}

type pipelineSchemaKey string

func (pipelineSchemaKey) MarshalText() ([]byte, error) { panic("schema key callback executed") }

func TestPipelineCompileStructuredSchemaAndCopies(t *testing.T) {
	t.Parallel()

	schema := map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer", "minimum": json.Number("9007199254740993")}}, "required": []string{"n"}, "additionalProperties": false}
	g := pipelineStructuredFixture(schema)
	c, err := CompilePipelineGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	schema["properties"].(map[string]any)["n"].(map[string]any)["minimum"] = 0
	copy := c.Graph()
	copy.Input.Schema["properties"].(map[string]any)["n"].(map[string]any)["minimum"] = 1
	copy.Stages[2].Input.Output.Schema["type"] = "string"
	if _, err := c.root.validate(json.RawMessage(`{"n":9007199254740993}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.root.validate(json.RawMessage(`{"n":9007199254740992}`)); !errors.Is(err, ErrInvalidStructuredOutput) {
		t.Fatal("lost exact schema precision", err)
	}
	if c.Graph().Stages[2].Input.Output.Schema["type"] != "object" {
		t.Fatal("schema copy alias")
	}

	// Plain typed JSON containers preserve encoding/json semantics, including
	// nil values and byte slices, before the existing schema compiler sees them.
	for _, value := range []any{map[string]string{"a": "b"}, []string{"a", "b"}, map[string]string(nil), []string(nil), []byte{1, 2, 3}, uint64(9007199254740993)} {
		c, err := CompilePipelineGraph(pipelineStructuredFixture(map[string]any{"const": value}))
		if err != nil {
			t.Fatal(value, err)
		}
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = c.root.validate(data); err != nil {
			t.Fatal(value, string(data), err)
		}
	}
}

func TestPipelineCompileInvalidSchemas(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	cycle := map[string]any{}
	cycle["cycle"] = cycle
	for _, tc := range []struct {
		name   string
		schema map[string]any
		edit   func(*PipelineGraph)
	}{
		{"missing", nil, nil},
		{"invalid keyword", map[string]any{"type": "not-a-schema-type"}, nil},
		{"remote reference", map[string]any{"$ref": "https://example.invalid/schema"}, nil},
		{"file reference", map[string]any{"$ref": "file:///tmp/private-schema"}, nil},
		{"custom marshaler", map[string]any{"type": pipelineSchemaMarshaler{&calls}}, nil},
		{"custom key", map[string]any{"const": map[pipelineSchemaKey]string{"x": "y"}}, nil},
		{"pointer", map[string]any{"const": new(int)}, nil},
		{"struct", map[string]any{"const": struct{ X int }{1}}, nil},
		{"function", map[string]any{"const": func() {}}, nil},
		{"nonstring keys", map[string]any{"const": map[int]int{1: 2}}, nil},
		{"invalid numeric JSON", map[string]any{"const": json.Number("01")}, nil},
		{"infinity", map[string]any{"minimum": math.Inf(1)}, nil},
		{"NaN", map[string]any{"minimum": math.NaN()}, nil},
		{"invalid UTF8", map[string]any{"title": string([]byte{255})}, nil},
		{"cycle", cycle, nil},
		{"empty structured", map[string]any{}, func(g *PipelineGraph) { g.Input.AllowEmpty = true }},
		{"schema byte bound", map[string]any{"type": "object"}, func(g *PipelineGraph) { g.Limits.MaxSchemaBytes = 4 }},
		{"schema depth bound", map[string]any{"properties": map[string]any{"x": map[string]any{"type": "string"}}}, func(g *PipelineGraph) { g.Limits.MaxSchemaDepth = 2 }},
		{"schema encoded byte bound", map[string]any{"title": strings.Repeat("<", 40)}, func(g *PipelineGraph) { g.Limits.MaxSchemaBytes = 100 }},
		{"schema aggregate bound", map[string]any{"title": strings.Repeat("x", 100)}, func(g *PipelineGraph) { g.Limits.MaxDescriptorBytes = 200 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := pipelineStructuredFixture(tc.schema)
			if tc.edit != nil {
				tc.edit(&g)
			}
			if c, err := CompilePipelineGraph(g); c != nil || !errors.Is(err, ErrPipelineGraph) {
				t.Fatal(c, err)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatal("schema executed custom marshal callback")
	}
}

func TestPipelineCompileConcurrentSnapshots(t *testing.T) {
	t.Parallel()

	g := pipelineStructuredFixture(map[string]any{"type": "object"})
	c, err := CompilePipelineGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				copy := c.Graph()
				copy.Input.Schema["type"] = "array"
				copy.Stages[0].Join.Required = []string{"private"}
				copy.Stages[0].Dependencies[0] = "private"
				c.StageOrder()[0] = "private"
			}
		}()
	}
	// The constructor relinquishes all input maps/slices. Mutation after it
	// returns can run concurrently with independent compiled descriptor reads.
	g.Input.Schema["type"] = "string"
	g.Stages[0].Dependencies[0] = "changed"
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent graph snapshots did not finish")
	}
	if c.Graph().Input.Schema["type"] != "object" || c.StageOrder()[0] != "root" {
		t.Fatal("immutable graph changed")
	}
}

func TestPipelineCompileCapacityBoundaries(t *testing.T) {
	t.Parallel()

	g := pipelineCompilerFixture()
	g.Limits = PipelineGraphLimits{MaxStages: 5, MaxEdges: 4, MaxDepth: 3, MaxFanOut: 2, MaxIDBytes: 10, MaxResponsibilityBytes: 24, MaxValueBytes: 256, MaxHistory: 94, MaxAttempts: 4, MaxWorkers: 1, CallbackTimeout: time.Nanosecond}
	c, err := CompilePipelineGraph(g)
	if err != nil || c.RecordCapacity() != 94 {
		t.Fatal("exact finite boundary rejected", c, err)
	}
	// Every capacity rejects negative configuration before work/callbacks. Zero
	// has the documented default semantics, including nil runtime capabilities.
	fields := []func(*PipelineGraphLimits) *int{
		func(l *PipelineGraphLimits) *int { return &l.MaxStages },
		func(l *PipelineGraphLimits) *int { return &l.MaxEdges },
		func(l *PipelineGraphLimits) *int { return &l.MaxDepth },
		func(l *PipelineGraphLimits) *int { return &l.MaxFanOut },
		func(l *PipelineGraphLimits) *int { return &l.MaxIDBytes },
		func(l *PipelineGraphLimits) *int { return &l.MaxResponsibilityBytes },
		func(l *PipelineGraphLimits) *int { return &l.MaxValueBytes },
		func(l *PipelineGraphLimits) *int { return &l.MaxSchemaBytes },
		func(l *PipelineGraphLimits) *int { return &l.MaxSchemaDepth },
		func(l *PipelineGraphLimits) *int { return &l.MaxDescriptorBytes },
		func(l *PipelineGraphLimits) *int { return &l.MaxHistory },
		func(l *PipelineGraphLimits) *int { return &l.MaxAttempts },
		func(l *PipelineGraphLimits) *int { return &l.MaxWorkers },
	}
	for i, field := range fields {
		input := pipelineCompilerFixture()
		*field(&input.Limits) = -1
		if c, err := CompilePipelineGraph(input); c != nil || !errors.Is(err, ErrPipelineGraph) {
			t.Fatal("negative capacity", i, c, err)
		}
	}
}

func TestPipelineCompileLocalReferencesAndProjection(t *testing.T) {
	t.Parallel()

	schema := map[string]any{"$defs": map[string]any{"count": map[string]any{"type": "integer", "minimum": 2}}, "$ref": "#/$defs/count"}
	c, err := CompilePipelineGraph(pipelineStructuredFixture(schema))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.root.validate(json.RawMessage(`2`)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.root.validate(json.RawMessage(`1`)); !errors.Is(err, ErrInvalidStructuredOutput) {
		t.Fatal("existing local reference validation lost", err)
	}
	g := pipelineCompilerFixture()
	// Explicit callback projection may omit data from an otherwise required
	// predecessor, but it cannot change either dependency/evidence order.
	g.Stages[0].Input.Sources = g.Stages[0].Input.Sources[1:]
	g.Stages[0].Input.IncludeRoot = true
	c, err = CompilePipelineGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Graph().Stages[0]; len(got.Input.Sources) != 1 || got.Input.Sources[0].EdgeID != "left-join" || !reflect.DeepEqual(got.Dependencies, []string{"right-join", "left-join"}) {
		t.Fatal("declared projection changed dependency evidence order", got)
	}
}

type pipelinePointerMarshaler string

func (*pipelinePointerMarshaler) MarshalJSON() ([]byte, error) {
	panic("schema pointer method invoked")
}

type pipelineByteMarshaler byte

func (*pipelineByteMarshaler) MarshalJSON() ([]byte, error) {
	panic("schema byte method invoked")
}

func TestPipelineCompileRejectsAddressableSchemaCallbacks(t *testing.T) {
	t.Parallel()

	for _, value := range []any{[]pipelinePointerMarshaler{"x"}, []pipelineByteMarshaler{1}} {
		if c, err := CompilePipelineGraph(pipelineStructuredFixture(map[string]any{"const": value})); c != nil || !errors.Is(err, ErrPipelineGraph) {
			t.Fatal(c, err)
		}
	}
}

func TestPipelineCompileHistoryFloorAndGenerationBudget(t *testing.T) {
	t.Parallel()

	text := PipelineValueContract{Kind: PipelineText, MaxBytes: 256}
	g := PipelineGraph{Input: text, Limits: PipelineGraphLimits{MaxStages: 5, MaxEdges: 4, MaxDepth: 5, MaxFanOut: 1, MaxHistory: 94, MaxAttempts: 4}}
	ids := []string{"root", "middle1", "middle2", "middle3", "leaf"}
	for i, id := range ids {
		stage := PipelineStage{ID: id, Participant: "a", Responsibility: "finite generation history", Input: PipelineInputTransform{Mode: PipelineIdentity, IncludeRoot: i == 0, Output: text}, Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchTerminal}}
		if i > 0 {
			edge := ids[i-1] + "-" + id
			stage.Dependencies = []string{edge}
			stage.Input.Sources = []PipelineTransformSource{{EdgeID: edge, Kind: PipelineText}}
			stage.Join = &PipelineJoinPolicy{Mode: PipelinePartial, MinimumSuccessful: 1, Unused: PipelineUnusedSettle, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineCancelWork, Select: func(context.Context, PipelineJoinInput) ([]string, error) { panic("compiler invoked join") }}
			g.Edges = append(g.Edges, PipelineEdge{ID: edge, From: ids[i-1], To: id, Kind: PipelineText, Condition: PipelineEdgeSuccess})
		}
		if i < len(ids)-1 {
			stage.Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { panic("compiler invoked branch") }}
		}
		g.Stages = append(g.Stages, stage)
	}
	compiled, err := CompilePipelineGraph(g)
	if err != nil || compiled.RecordCapacity() != 94 {
		t.Fatal("admission floor changed", compiled, err)
	}
	// Source-derived W3 schedule, not an executed-generation claim: retire the
	// first three nonleaf generations at their held branch (4 root records,
	// 5 intermediate records); retire leaf generations at held output policy
	// (3 records). The final generations seal (5,6,6 records respectively).
	retainedRoot := 3*4 + 5
	retainedMiddle := 3 * (3*5 + 6)
	retainedLeaf := 3*3 + 6
	if retainedRoot+retainedMiddle+retainedLeaf != 95 || retainedRoot+retainedMiddle+retainedLeaf <= compiled.RecordCapacity() {
		t.Fatal("history floor mistaken for an upper bound")
	}
	// Host-configured runtime history is independent of the admission floor.
	g.Limits.MaxHistory = 95
	expanded, err := CompilePipelineGraph(g)
	if err != nil || expanded.RecordCapacity() != 94 || expanded.Graph().Limits.MaxHistory != 95 {
		t.Fatal(expanded, err)
	}
	// Other admission limits still apply; the descriptor floor alone is not
	// the minimum valid budget for an independently enlarged worker limit.
	g.Limits.MaxWorkers = 100
	g.Limits.MaxHistory = 100
	workers, err := CompilePipelineGraph(g)
	if err != nil || workers.RecordCapacity() != 94 {
		t.Fatal(workers, err)
	}
	g.Limits.MaxHistory = 94
	if c, err := CompilePipelineGraph(g); c != nil || !errors.Is(err, ErrPipelineGraph) {
		t.Fatal("worker/history contradiction accepted", c, err)
	}
	g.Limits.MaxWorkers = 0
	g.Limits.MaxHistory = 0
	defaults, err := CompilePipelineGraph(g)
	if err != nil || defaults.Graph().Limits.MaxHistory != 8192 || defaults.RecordCapacity() != 94 {
		t.Fatal("default history changed", defaults, err)
	}
}
