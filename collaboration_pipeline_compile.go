package agents

import (
	"container/heap"
	"encoding"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"
)

func pipelineInvalid(rule string) error { return fmt.Errorf("%w: %s", ErrPipelineGraph, rule) }

func normalizePipelineLimits(l PipelineGraphLimits) (PipelineGraphLimits, error) {
	fields := []*int{&l.MaxStages, &l.MaxEdges, &l.MaxDepth, &l.MaxFanOut, &l.MaxIDBytes, &l.MaxResponsibilityBytes, &l.MaxValueBytes, &l.MaxSchemaBytes, &l.MaxSchemaDepth, &l.MaxDescriptorBytes, &l.MaxHistory, &l.MaxAttempts, &l.MaxWorkers}
	defaults := []int{128, 512, 128, 128, 256, 16 << 10, 1 << 20, 64 << 10, 64, 4 << 20, 8192, 4, 8}
	for i, p := range fields {
		if *p < 0 {
			return l, pipelineInvalid("negative capacity")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if l.MaxIDBytes > 256 || l.MaxSchemaDepth > 64 || l.MaxWorkers > l.MaxHistory || l.CallbackTimeout < 0 {
		return l, pipelineInvalid("invalid capacity or callback timeout")
	}
	if l.CallbackTimeout == 0 {
		l.CallbackTimeout = 30 * time.Second
	}
	// Check arithmetic for the descriptor-based history admission floor before
	// graph allocation. This does not bound all later generation history or
	// reserve runtime capacity; admission separately reserves MaxHistory.
	maxInt := int(^uint(0) >> 1)
	if l.MaxStages > maxInt/4 || l.MaxEdges > maxInt-2*l.MaxStages || l.MaxAttempts > (maxInt-l.MaxEdges-2*l.MaxStages)/(4*l.MaxStages) {
		return l, pipelineInvalid("record capacity overflows")
	}
	return l, nil
}

// CompilePipelineGraph copies and validates the complete fixed DAG. The returned
// object contains only declarations and local schema validators. It does not
// borrow agents, read channels, invoke callbacks, check provider readiness or
// make stage execution eligible. W1/C3/W3/W2 remain the future runtime owners.
func CompilePipelineGraph(input PipelineGraph) (*CompiledPipelineGraph, error) {
	limits, err := normalizePipelineLimits(input.Limits)
	if err != nil {
		return nil, err
	}
	if len(input.Stages) == 0 || len(input.Stages) > limits.MaxStages || len(input.Edges) > limits.MaxEdges {
		return nil, pipelineInvalid("stage or edge count")
	}
	budget := limits.MaxDescriptorBytes
	g := &CompiledPipelineGraph{graph: PipelineGraph{Limits: limits}}
	g.graph.Input, g.root, err = compilePipelineContract(input.Input, limits, &budget)
	if err != nil {
		return nil, err
	}
	n := len(input.Stages)
	g.graph.Stages = make([]PipelineStage, n)
	g.incoming, g.outgoing = make([][]int, n), make([][]int, n)
	g.inputs, g.outputs = make([]*outputValidator, n), make([]*outputValidator, n)
	stages := make(map[string]int, n)
	for i, s := range input.Stages {
		if _, exists := stages[s.ID]; exists {
			return nil, pipelineInvalid("duplicate stage ID")
		}
		s.ID, err = copyPipelineLabel(s.ID, limits.MaxIDBytes, &budget)
		if err != nil {
			return nil, err
		}
		s.Participant, err = copyPipelineLabel(s.Participant, limits.MaxIDBytes, &budget)
		if err != nil {
			return nil, err
		}
		s.Responsibility, err = copyPipelineLabel(s.Responsibility, limits.MaxResponsibilityBytes, &budget)
		if err != nil {
			return nil, err
		}
		stages[s.ID] = i
		if len(s.Dependencies) > limits.MaxEdges || len(s.Input.Sources) > len(s.Dependencies) {
			return nil, pipelineInvalid("dependency or transform source count")
		}
		s.Dependencies, err = copyPipelineLabels(s.Dependencies, limits, &budget)
		if err != nil {
			return nil, err
		}
		if len(s.Input.Mode) > 32 || len(s.Branch.Mode) > 32 || len(s.Branch.Empty) > 32 || len(s.Branch.OnError) > 32 {
			return nil, pipelineInvalid("unknown descriptor mode")
		}
		s.Input.Mode = PipelineTransformMode(strings.Clone(string(s.Input.Mode)))
		s.Branch.Mode = PipelineBranchMode(strings.Clone(string(s.Branch.Mode)))
		s.Branch.Empty = PipelineEmptyPolicy(strings.Clone(string(s.Branch.Empty)))
		s.Branch.OnError = PipelineUnsatisfiedPolicy(strings.Clone(string(s.Branch.OnError)))
		s.Input.Sources = append([]PipelineTransformSource(nil), s.Input.Sources...)
		for k := range s.Input.Sources {
			if len(s.Input.Sources[k].Kind) > 16 {
				return nil, pipelineInvalid("unknown transform source kind")
			}
			s.Input.Sources[k].Kind = PipelineValueKind(strings.Clone(string(s.Input.Sources[k].Kind)))
			s.Input.Sources[k].EdgeID, err = copyPipelineLabel(s.Input.Sources[k].EdgeID, limits.MaxIDBytes, &budget)
			if err != nil {
				return nil, err
			}
		}
		s.Input.Output, g.inputs[i], err = compilePipelineContract(s.Input.Output, limits, &budget)
		if err != nil {
			return nil, fmt.Errorf("%w (stage %d input)", err, i)
		}
		s.Output, g.outputs[i], err = compilePipelineContract(s.Output, limits, &budget)
		if err != nil {
			return nil, fmt.Errorf("%w (stage %d output)", err, i)
		}
		if s.Join != nil {
			j := *s.Join
			if len(j.Mode) > 32 || len(j.Unselected) > 32 || len(j.Failure) > 32 || len(j.PartialData) > 32 || len(j.Empty) > 32 || len(j.Unsatisfied) > 32 || len(j.Unused) > 32 {
				return nil, pipelineInvalid("unknown join mode")
			}
			j.Mode = PipelineJoinMode(strings.Clone(string(j.Mode)))
			j.Unselected = PipelineUnselectedPolicy(strings.Clone(string(j.Unselected)))
			j.Failure = PipelineFailurePolicy(strings.Clone(string(j.Failure)))
			j.PartialData = PipelinePartialDataPolicy(strings.Clone(string(j.PartialData)))
			j.Empty = PipelineEmptyPolicy(strings.Clone(string(j.Empty)))
			j.Unsatisfied = PipelineUnsatisfiedPolicy(strings.Clone(string(j.Unsatisfied)))
			j.Unused = PipelineUnusedBranchPolicy(strings.Clone(string(j.Unused)))
			if len(j.Required) > len(s.Dependencies) {
				return nil, pipelineInvalid("required join set count")
			}
			j.Required, err = copyPipelineLabels(j.Required, limits, &budget)
			if err != nil {
				return nil, err
			}
			s.Join = &j
		}
		g.graph.Stages[i] = s
	}

	g.graph.Edges = make([]PipelineEdge, len(input.Edges))
	edges := make(map[string]int, len(input.Edges))
	pairs := make(map[[2]int]bool, len(input.Edges))
	for i, e := range input.Edges {
		if _, exists := edges[e.ID]; exists {
			return nil, pipelineInvalid("duplicate edge ID")
		}
		e.ID, err = copyPipelineLabel(e.ID, limits.MaxIDBytes, &budget)
		if err != nil {
			return nil, err
		}
		e.From, err = copyPipelineLabel(e.From, limits.MaxIDBytes, &budget)
		if err != nil {
			return nil, err
		}
		e.To, err = copyPipelineLabel(e.To, limits.MaxIDBytes, &budget)
		if err != nil {
			return nil, err
		}
		from, fromOK := stages[e.From]
		to, toOK := stages[e.To]
		if !fromOK || !toOK || from == to || pairs[[2]int{from, to}] {
			return nil, pipelineInvalid("missing, self or conflicting edge reference")
		}
		if e.Condition == 0 || e.Condition&^PipelineEdgeSettled != 0 || e.Kind != g.graph.Stages[from].Output.Kind {
			return nil, pipelineInvalid("edge condition or output kind")
		}
		if len(g.outgoing[from]) >= limits.MaxFanOut {
			return nil, pipelineInvalid("fanout limit")
		}
		e.Kind = g.graph.Stages[from].Output.Kind
		pairs[[2]int{from, to}] = true
		edges[e.ID] = i
		g.graph.Edges[i] = e
		g.outgoing[from] = append(g.outgoing[from], i)
		g.incoming[to] = append(g.incoming[to], i)
	}

	for i, s := range g.graph.Stages {
		if len(s.Dependencies) != len(g.incoming[i]) {
			return nil, pipelineInvalid("declared dependencies do not match incoming edges")
		}
		ordered := make([]int, len(s.Dependencies))
		positions := make(map[string]int, len(ordered))
		for k, id := range s.Dependencies {
			e, exists := edges[id]
			if !exists || g.graph.Edges[e].To != s.ID {
				return nil, pipelineInvalid("missing or foreign dependency edge")
			}
			positions[id], ordered[k] = k, e
		}
		g.incoming[i] = ordered
		if err := validatePipelineTransform(s, g.graph, positions); err != nil {
			return nil, fmt.Errorf("%w (stage %d)", err, i)
		}
		if err := validatePipelineBranch(s.Branch, len(g.outgoing[i])); err != nil {
			return nil, fmt.Errorf("%w (stage %d)", err, i)
		}
		if err := validatePipelineJoin(s.Join, ordered, g.graph); err != nil {
			return nil, fmt.Errorf("%w (stage %d)", err, i)
		}
	}
	if err := g.compileOrder(stages); err != nil {
		return nil, err
	}
	// Descriptor-based history admission floor, not an upper bound on execution
	// history. W3 generations can retain additional output/join/decision records.
	// MaxHistory is the runtime hard budget, including terminal recovery space.
	g.records = 2*n + len(g.graph.Edges) + 4*n*limits.MaxAttempts
	if g.records > limits.MaxHistory {
		return nil, pipelineInvalid("insufficient causal history capacity")
	}
	return g, nil
}

func copyPipelineLabel(s string, max int, budget *int) (string, error) {
	if len(s) > max || len(s) > *budget || !utf8.ValidString(s) || strings.TrimSpace(s) == "" {
		return "", pipelineInvalid("invalid or oversized descriptor text")
	}
	*budget -= len(s)
	return strings.Clone(s), nil
}

func copyPipelineLabels(values []string, l PipelineGraphLimits, budget *int) ([]string, error) {
	out := make([]string, len(values))
	seen := make(map[string]bool, len(values))
	for i, v := range values {
		if seen[v] {
			return nil, pipelineInvalid("duplicate descriptor reference")
		}
		var err error
		out[i], err = copyPipelineLabel(v, l.MaxIDBytes, budget)
		if err != nil {
			return nil, err
		}
		seen[v] = true
	}
	return out, nil
}

func compilePipelineContract(c PipelineValueContract, l PipelineGraphLimits, budget *int) (PipelineValueContract, *outputValidator, error) {
	if c.MaxBytes <= 0 || c.MaxBytes > l.MaxValueBytes {
		return c, nil, pipelineInvalid("invalid value byte capacity")
	}
	switch c.Kind {
	case PipelineText:
		c.Kind = PipelineText
		if c.Schema != nil {
			return c, nil, pipelineInvalid("text contract has a structured schema")
		}
		return c, nil, nil
	case PipelineStructured:
		c.Kind = PipelineStructured
		if c.Schema == nil || c.AllowEmpty {
			return c, nil, pipelineInvalid("structured contract needs a schema and disallows empty data")
		}
	default:
		return c, nil, pipelineInvalid("unknown value kind")
	}
	remaining := l.MaxSchemaBytes
	if *budget < remaining {
		remaining = *budget
	}
	value, err := snapshotPipelineSchema(reflect.ValueOf(c.Schema), l.MaxSchemaDepth, &remaining)
	if err != nil {
		return c, nil, err
	}
	data, err := json.Marshal(value)
	if err != nil || len(data) > l.MaxSchemaBytes || len(data) > *budget {
		return c, nil, pipelineInvalid("invalid or oversized schema JSON")
	}
	*budget -= len(data)
	// This is the existing OutputSchema compiler and dialect, with its local
	// resource loader and canonical numeric document. No second validator.
	validator, err := compileOutputSchema(value.(map[string]any))
	if err != nil {
		return c, nil, fmt.Errorf("%w: %w", ErrPipelineGraph, err)
	}
	c.Schema = validator.document
	return c, validator, nil
}

func pipelineSchemaMarshals(t reflect.Type) bool {
	jsonType := reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	textType := reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
	return t.Implements(jsonType) || t.Implements(textType) || reflect.PointerTo(t).Implements(jsonType) || reflect.PointerTo(t).Implements(textType)
}

// Snapshot JSON data before invoking the shared compiler. Reflection copies
// ordinary typed maps/slices without calling serializers. A finite depth and
// node/byte budget also reject cycles and excessively wide containers. This is
// transport-shape copying only; schema keywords are validated by output.go.
func snapshotPipelineSchema(v reflect.Value, depth int, budget *int) (any, error) {
	if depth <= 0 || *budget <= 0 {
		return nil, pipelineInvalid("schema depth or data capacity")
	}
	*budget--
	if !v.IsValid() {
		return nil, nil
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil, nil
		}
		return snapshotPipelineSchema(v.Elem(), depth, budget)
	}
	if pipelineSchemaMarshals(v.Type()) {
		return nil, pipelineInvalid("schema custom marshalers are unsupported")
	}
	if number, ok := v.Interface().(json.Number); ok {
		if len(number) > *budget {
			return nil, pipelineInvalid("schema number capacity")
		}
		*budget -= len(number)
		return json.Number(strings.Clone(string(number))), nil
	}
	switch v.Kind() {
	case reflect.Map:
		if v.IsNil() {
			return nil, nil
		}
		if v.Type().Key().Kind() != reflect.String || v.Len() > *budget {
			return nil, pipelineInvalid("schema object shape or capacity")
		}
		out := make(map[string]any, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			if pipelineSchemaMarshals(iter.Key().Type()) {
				return nil, pipelineInvalid("schema custom key marshalers are unsupported")
			}
			key := iter.Key().String()
			if len(key) > *budget || !utf8.ValidString(key) {
				return nil, pipelineInvalid("schema key capacity or encoding")
			}
			*budget -= len(key)
			value, err := snapshotPipelineSchema(iter.Value(), depth-1, budget)
			if err != nil {
				return nil, err
			}
			out[strings.Clone(key)] = value
		}
		return out, nil
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return nil, nil
		}
		if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
			if pipelineSchemaMarshals(v.Type().Elem()) {
				return nil, pipelineInvalid("schema byte element marshalers are unsupported")
			}
			// encoding/json encodes byte slices as base64 strings, not arrays.
			// Check multiplication before computing the encoded byte count.
			if v.Len() > (*budget/4)*3 {
				return nil, pipelineInvalid("schema byte string capacity")
			}
			data := make([]byte, v.Len())
			for i := range data {
				data[i] = byte(v.Index(i).Uint())
			}
			encoded := base64.StdEncoding.EncodeToString(data)
			*budget -= len(encoded)
			return encoded, nil
		}
		if v.Len() > *budget {
			return nil, pipelineInvalid("schema array capacity")
		}
		out := make([]any, v.Len())
		for i := range out {
			value, err := snapshotPipelineSchema(v.Index(i), depth-1, budget)
			if err != nil {
				return nil, err
			}
			out[i] = value
		}
		return out, nil
	case reflect.String:
		s := v.String()
		if len(s) > *budget || !utf8.ValidString(s) {
			return nil, pipelineInvalid("schema string capacity or encoding")
		}
		*budget -= len(s)
		return strings.Clone(s), nil
	case reflect.Bool:
		return v.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint(), nil
	case reflect.Float32:
		return float32(v.Float()), nil
	case reflect.Float64:
		return v.Float(), nil
	default:
		return nil, pipelineInvalid("schema requires plain JSON data")
	}
}

func validatePipelineTransform(s PipelineStage, g PipelineGraph, positions map[string]int) error {
	t := s.Input
	if len(s.Dependencies) == 0 && (!t.IncludeRoot || len(t.Sources) != 0 || s.Join != nil) {
		return pipelineInvalid("root stage requires an explicit root transform and no join")
	}
	if !t.IncludeRoot && len(t.Sources) == 0 {
		return pipelineInvalid("transform has no declared input")
	}
	previous := -1
	var source PipelineValueContract
	if t.IncludeRoot {
		source = g.Input
	}
	for _, p := range t.Sources {
		position, exists := positions[p.EdgeID]
		if !exists || position <= previous {
			return pipelineInvalid("transform sources must be an ordered dependency subset")
		}
		previous = position
		var edge PipelineEdge
		for _, e := range g.Edges {
			if e.ID == p.EdgeID {
				edge = e
				break
			}
		}
		if p.Kind != edge.Kind {
			return pipelineInvalid("transform source kind mismatch")
		}
		for _, stage := range g.Stages {
			if stage.ID == edge.From {
				source = stage.Output
				break
			}
		}
	}
	switch t.Mode {
	case PipelineIdentity:
		count := len(t.Sources)
		if t.IncludeRoot {
			count++
		}
		if count != 1 || t.Apply != nil || !reflect.DeepEqual(source, t.Output) {
			return pipelineInvalid("identity requires one input and the identical value contract")
		}
	case PipelineTransform:
		if t.Apply == nil {
			return pipelineInvalid("transform callback is required")
		}
	default:
		return pipelineInvalid("unknown transform mode")
	}
	return nil
}

func pipelineEmpty(p PipelineEmptyPolicy) bool {
	return p == PipelineEmptyReject || p == PipelineEmptyAllow
}
func pipelineUnsatisfied(p PipelineUnsatisfiedPolicy) bool {
	return p == PipelineWaitDeadline || p == PipelineCancelStage || p == PipelineCancelWork
}
func validatePipelineBranch(p PipelineBranchPolicy, outgoing int) error {
	if p.Mode == PipelineBranchSelect {
		if outgoing == 0 || p.MaxSelected <= 0 || p.MaxSelected > outgoing || p.Select == nil || !pipelineEmpty(p.Empty) || !pipelineUnsatisfied(p.OnError) {
			return pipelineInvalid("invalid branch selection policy")
		}
		return nil
	}
	if p.MaxSelected != 0 || p.Select != nil || p.Empty != "" || p.OnError != "" {
		return pipelineInvalid("selection fields on a nonselecting branch")
	}
	if (outgoing == 0 && p.Mode != PipelineBranchTerminal) || (outgoing > 0 && p.Mode != PipelineBranchAll) {
		return pipelineInvalid("branch mode does not match outgoing edges")
	}
	return nil
}

func validatePipelineJoin(p *PipelineJoinPolicy, incoming []int, g PipelineGraph) error {
	if len(incoming) == 0 {
		if p != nil {
			return pipelineInvalid("root stage cannot join")
		}
		return nil
	}
	if p == nil || !pipelineEmpty(p.Empty) || !pipelineUnsatisfied(p.Unsatisfied) || (p.Failure != PipelineFailureWait && p.Failure != PipelineFailureCancel) || (p.PartialData != PipelinePartialDataOmit && p.PartialData != PipelinePartialDataInclude) {
		return pipelineInvalid("missing or incomplete join policy")
	}
	if p.Unselected != PipelineUnselectedExclude && p.Unselected != PipelineUnselectedUnsatisfied && p.Unselected != PipelineUnselectedInclude {
		return pipelineInvalid("unknown unselected input policy")
	}
	if p.Mode != PipelineAllSettled && p.Unselected == PipelineUnselectedInclude {
		return pipelineInvalid("skipped inputs cannot count as successful")
	}
	if p.Mode != PipelinePartial && (p.MinimumSuccessful != 0 || len(p.Required) != 0 || p.Unused != "" || p.Select != nil) {
		return pipelineInvalid("partial fields on a nonpartial join")
	}
	switch p.Mode {
	case PipelineAllSuccessful:
		if p.PartialData != PipelinePartialDataOmit {
			return pipelineInvalid("all-successful cannot consume failed partial data")
		}
		for _, index := range incoming {
			if g.Edges[index].Condition != PipelineEdgeSuccess {
				return pipelineInvalid("all-successful needs successful edge conditions")
			}
		}
	case PipelineAllSettled:
		for _, index := range incoming {
			if g.Edges[index].Condition != PipelineEdgeSettled {
				return pipelineInvalid("all-settled must retain all terminal outcome kinds")
			}
		}
	case PipelinePartial:
		if p.Select == nil || (p.Unused != PipelineUnusedCancel && p.Unused != PipelineUnusedSettle) || p.Empty != PipelineEmptyReject || p.MinimumSuccessful < 0 || (p.MinimumSuccessful == 0) == (len(p.Required) == 0) {
			return pipelineInvalid("partial requires one threshold or required set, selector and unused policy")
		}
		possible := make(map[string]bool, len(incoming))
		for _, index := range incoming {
			e := g.Edges[index]
			if e.Condition&PipelineEdgeSuccess != 0 {
				possible[e.ID] = true
			}
		}
		if p.MinimumSuccessful > len(possible) {
			return pipelineInvalid("impossible partial success threshold")
		}
		for _, id := range p.Required {
			if !possible[id] {
				return pipelineInvalid("required success edge is missing or cannot succeed")
			}
		}
	default:
		return pipelineInvalid("unknown join mode")
	}
	return nil
}

// Integer heap ensures stable declaration-index priority, even when an earlier
// stage becomes ready after a later root. No map iteration selects graph order.
type pipelineIndexHeap []int

func (h pipelineIndexHeap) Len() int           { return len(h) }
func (h pipelineIndexHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h pipelineIndexHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *pipelineIndexHeap) Push(v any)        { *h = append(*h, v.(int)) }
func (h *pipelineIndexHeap) Pop() any {
	old := *h
	v := old[len(old)-1]
	*h = old[:len(old)-1]
	return v
}
func (g *CompiledPipelineGraph) compileOrder(stages map[string]int) error {
	degree, depth := make([]int, len(g.incoming)), make([]int, len(g.incoming))
	ready := &pipelineIndexHeap{}
	for i := range degree {
		degree[i] = len(g.incoming[i])
		if degree[i] == 0 {
			depth[i] = 1
			heap.Push(ready, i)
		}
	}
	for ready.Len() > 0 {
		i := heap.Pop(ready).(int)
		g.order = append(g.order, i)
		if depth[i] > g.graph.Limits.MaxDepth {
			return pipelineInvalid("graph depth limit")
		}
		for _, index := range g.outgoing[i] {
			j := stages[g.graph.Edges[index].To]
			if depth[j] <= depth[i] {
				depth[j] = depth[i] + 1
			}
			degree[j]--
			if degree[j] == 0 {
				heap.Push(ready, j)
			}
		}
	}
	if len(g.order) != len(g.graph.Stages) {
		return pipelineInvalid("graph cycle")
	}
	return nil
}

// Graph returns an independent canonical descriptor copy in declaration order.
// Functions retain their original host closure; copying does not prove purity.
func (g *CompiledPipelineGraph) Graph() PipelineGraph {
	out := g.graph
	out.Input.Schema = copyOutputSchema(out.Input.Schema)
	out.Stages = append([]PipelineStage(nil), out.Stages...)
	out.Edges = append([]PipelineEdge(nil), out.Edges...)
	for i := range out.Stages {
		s := &out.Stages[i]
		s.Dependencies = append([]string(nil), s.Dependencies...)
		s.Input.Sources = append([]PipelineTransformSource(nil), s.Input.Sources...)
		s.Input.Output.Schema = copyOutputSchema(s.Input.Output.Schema)
		s.Output.Schema = copyOutputSchema(s.Output.Schema)
		if s.Join != nil {
			j := *s.Join
			j.Required = append([]string(nil), j.Required...)
			s.Join = &j
		}
	}
	return out
}

// StageOrder returns stable topological StageIDs; ties follow declaration order.
// Dependency evidence order is instead each stage's explicit Dependencies list.
func (g *CompiledPipelineGraph) StageOrder() []string {
	out := make([]string, len(g.order))
	for i, index := range g.order {
		out[i] = g.graph.Stages[index].ID
	}
	return out
}

// RecordCapacity returns the descriptor-based history admission floor checked
// by compilation. MaxHistory must also satisfy other configured limits. This is
// not an upper bound on retained execution history: optional W3 generations can
// consume more. Common admission reserves MaxHistory; history exhaustion stops
// the collaboration with ErrWorkLimit while protecting terminal recovery.
// This method reserves no runtime capacity and counts no native attempts.
func (g *CompiledPipelineGraph) RecordCapacity() int { return g.records }
