package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"
)

// Installed declarations are inert copies of normalized owners, not another
// pattern engine. Omitted schema/responsibility content still requires rebinding.
type checkpointInstalledRecipes struct {
	Revision   checkpointOwnerRevision     `json:"revision"`
	Room       *checkpointRoomRecipe       `json:"room"`
	Connection *checkpointConnectionRecipe `json:"connection"`
	Pipeline   *checkpointPipelineRecipe   `json:"pipeline"`
}
type checkpointRoomRecipe struct {
	Required        []RoomParticipantRequirement `json:"required"`
	Groups          []PeerGroup                  `json:"groups"`
	MaxAdmittedWork uint64                       `json:"maxAdmittedWork"`
	MaxElapsed      int64                        `json:"maxElapsed"`
}
type checkpointConnectionRecipe struct {
	Participants []string                `json:"participants"`
	Review       *checkpointReviewRecipe `json:"review"`
}
type checkpointReviewRecipe struct {
	Author           string `json:"author"`
	Reviewer         string `json:"reviewer"`
	MaxRevisions     uint64 `json:"maxRevisions"`
	MaxArtifactBytes uint64 `json:"maxArtifactBytes"`
	MaxReviewBytes   uint64 `json:"maxReviewBytes"`
	MaxGuidanceBytes uint64 `json:"maxGuidanceBytes"`
	Exhaustion       string `json:"exhaustion"`
}
type checkpointRecipeContract struct {
	Kind       PipelineValueKind      `json:"kind"`
	MaxBytes   uint64                 `json:"maxBytes"`
	AllowEmpty bool                   `json:"allowEmpty"`
	Schema     checkpointContentValue `json:"schema"`
}
type checkpointRecipeStage struct {
	ID             string                    `json:"id"`
	Participant    string                    `json:"participant"`
	Responsibility checkpointContentValue    `json:"responsibility"`
	Dependencies   []string                  `json:"dependencies"`
	InputMode      PipelineTransformMode     `json:"inputMode"`
	IncludeRoot    bool                      `json:"includeRoot"`
	Sources        []PipelineTransformSource `json:"sources"`
	Input          checkpointRecipeContract  `json:"input"`
	Output         checkpointRecipeContract  `json:"output"`
	Branch         checkpointRecipeBranch    `json:"branch"`
	Join           *checkpointRecipeJoin     `json:"join"`
}
type checkpointRecipeBranch struct {
	Mode        PipelineBranchMode        `json:"mode"`
	MaxSelected uint64                    `json:"maxSelected"`
	Empty       PipelineEmptyPolicy       `json:"empty"`
	OnError     PipelineUnsatisfiedPolicy `json:"onError"`
}
type checkpointRecipeJoin struct {
	Mode              PipelineJoinMode           `json:"mode"`
	Unselected        PipelineUnselectedPolicy   `json:"unselected"`
	Failure           PipelineFailurePolicy      `json:"failure"`
	PartialData       PipelinePartialDataPolicy  `json:"partialData"`
	Empty             PipelineEmptyPolicy        `json:"empty"`
	Unsatisfied       PipelineUnsatisfiedPolicy  `json:"unsatisfied"`
	MinimumSuccessful uint64                     `json:"minimumSuccessful"`
	Required          []string                   `json:"required"`
	Unused            PipelineUnusedBranchPolicy `json:"unused"`
}
type checkpointRecipeLimits struct {
	Stages, Edges, Depth, FanOut, IDBytes, ResponsibilityBytes uint64
	ValueBytes, SchemaBytes, SchemaDepth, DescriptorBytes      uint64
	History, Attempts, Workers                                 uint64
	CallbackTimeout                                            int64
}
type checkpointPipelineRecipe struct {
	Input       checkpointRecipeContract `json:"input"`
	Stages      []checkpointRecipeStage  `json:"stages"`
	Edges       []PipelineEdge           `json:"edges"`
	Order       []string                 `json:"order"`
	Limits      checkpointRecipeLimits   `json:"limits"`
	NeedsRebind bool                     `json:"needsRebind"`
}

// Charge recipe slice storage cumulatively against the reader's byte ceiling,
// across current and historical rows, before decoding any typed descriptor.
// Only this closed DTO is inspected; raw JSON remains under lexical bounds.
func checkpointRecipeDecodeShape(t reflect.Type) *checkpointJSONShape {
	if t == reflect.TypeOf(json.RawMessage{}) {
		return nil
	}
	switch t.Kind() {
	case reflect.Pointer:
		return checkpointRecipeDecodeShape(t.Elem())
	case reflect.Slice:
		return &checkpointJSONShape{itemBytes: uint64(t.Elem().Size()), element: checkpointRecipeDecodeShape(t.Elem())}
	case reflect.Struct:
		s := &checkpointJSONShape{fields: map[string]*checkpointJSONShape{}}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if name == "" {
				name = f.Name
			}
			s.fields[name] = checkpointRecipeDecodeShape(f.Type)
		}
		return s
	}
	return nil
}

func checkpointRecipePolicyKinds(review, status bool, graph *CompiledPipelineGraph) map[string]bool {
	installed := map[string]bool{"review_revise": review, "pipeline_status": status}
	if graph != nil {
		for _, s := range graph.graph.Stages {
			installed["pipeline_transform"] = installed["pipeline_transform"] || s.Input.Apply != nil
			installed["pipeline_branch"] = installed["pipeline_branch"] || s.Branch.Select != nil
			installed["pipeline_join"] = installed["pipeline_join"] || s.Join != nil && s.Join.Select != nil
		}
	}
	return installed
}

// Visit only normalized plain JSON data. Check its encoded size, depth and
// value count before Marshal can allocate its whole output or sorted key list.
// This path calls no caller serializer, String or Error method.
func checkpointRecipeSchemaFits(schema any, b checkpointContentBounds) bool {
	remaining, values := b.MaxBytes, b.MaxFields
	charge := func(n uint64) bool {
		if n > remaining {
			return false
		}
		remaining -= n
		return true
	}
	stringFits := func(text string) bool {
		if uint64(len(text)) > remaining || !utf8.ValidString(text) || !charge(2) {
			return false
		}
		for _, r := range text {
			n := uint64(utf8.RuneLen(r))
			switch r {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				n = 2
			case '<', '>', '&', '\u2028', '\u2029':
				n = 6
			default:
				if r < 0x20 {
					n = 6
				}
			}
			if !charge(n) {
				return false
			}
		}
		return true
	}
	var visit func(any, uint64) bool
	visit = func(value any, depth uint64) bool {
		if depth > b.MaxDepth || values == 0 {
			return false
		}
		values--
		switch v := value.(type) {
		case nil:
			return charge(4)
		case bool:
			if v {
				return charge(4)
			}
			return charge(5)
		case string:
			return stringFits(v)
		case json.Number:
			return charge(uint64(len(v)))
		case []any:
			if v == nil {
				return charge(4)
			}
			if uint64(len(v)) > values || !charge(2) {
				return false
			}
			for i, item := range v {
				if i > 0 && !charge(1) || !visit(item, depth+1) {
					return false
				}
			}
			return true
		case map[string]any:
			if v == nil {
				return charge(4)
			}
			if uint64(len(v)) > values || !charge(2) {
				return false
			}
			i := 0
			for key, item := range v {
				if i > 0 && !charge(1) || !stringFits(key) || !charge(1) || !visit(item, depth+1) {
					return false
				}
				i++
			}
			return true
		}
		return false
	}
	return visit(schema, 0)
}

func checkpointRecipeSchemaContent(c checkpointContentConfiguration, v *checkpointInstalledRecipes) error {
	if v == nil || v.Pipeline == nil {
		return nil
	}
	b, _ := c.category("work_messages")
	check := func(schema checkpointContentValue) error {
		if schema.Category != "work_messages" {
			return checkpointFailure(errCheckpointInvalid, "recipe_schema_category", nil)
		}
		if err := checkpointValidateContent(c, schema); err != nil {
			return err
		}
		if schema.State == "included" {
			return checkpointScanJSON([]byte(*schema.Text), checkpointContentReadLimits(b))
		}
		return nil
	}
	if err := check(v.Pipeline.Input.Schema); err != nil {
		return err
	}
	for _, s := range v.Pipeline.Stages {
		if err := check(s.Input.Schema); err != nil {
			return err
		}
		if err := check(s.Output.Schema); err != nil {
			return err
		}
	}
	return nil
}

func checkpointRecipeProjectContract(c checkpointContentConfiguration, v PipelineValueContract) (checkpointRecipeContract, error) {
	out := checkpointRecipeContract{Kind: v.Kind, MaxBytes: uint64(v.MaxBytes), AllowEmpty: v.AllowEmpty}
	text := ""
	// Do not examine or marshal content when its category is disabled.
	if bounds, enabled := c.category("work_messages"); enabled && v.Schema != nil {
		if !checkpointRecipeSchemaFits(v.Schema, bounds) {
			return out, checkpointFailure(errCheckpointLimit, "recipe_schema_bounds", nil)
		}
		raw, err := json.Marshal(v.Schema)
		if err != nil {
			return out, checkpointFailure(errCheckpointInvalid, "recipe_schema", nil)
		}
		text = string(raw)
	}
	var err error
	out.Schema, err = checkpointProjectText(c, "work_messages", text, nil, v.Schema != nil, true)
	return out, err
}
func (h *Collaboration) checkpointRecipes(c checkpointContentConfiguration, held ...*controller) (*checkpointInstalledRecipes, error) {
	if h.room == nil && h.options.Connection == nil && h.pipeline == nil {
		return nil, nil
	}
	rev := CoordinatorRevision{Peer: h.peerRevisionLocked(held...), Work: h.workReadSetLocked()}
	if h.coordinator != nil {
		rev.State = h.coordinator.revision
	}
	out := &checkpointInstalledRecipes{Revision: checkpointProjectRevision(rev)}
	if r := h.room; r != nil {
		out.Room = &checkpointRoomRecipe{Required: r.options.Required, Groups: r.options.Groups, MaxAdmittedWork: uint64(r.options.MaxAdmittedWork), MaxElapsed: int64(r.options.MaxElapsed)}
	}
	if v := h.options.Connection; v != nil {
		out.Connection = &checkpointConnectionRecipe{Participants: append([]string(nil), v.Participants[:]...)}
		if r := v.ReviewRevise; r != nil {
			out.Connection.Review = &checkpointReviewRecipe{r.Author, r.Reviewer, uint64(*r.MaxRevisions), uint64(r.MaxArtifactBytes), uint64(r.MaxReviewBytes), uint64(r.MaxGuidanceBytes), r.Exhaustion}
		}
	}
	if h.pipeline == nil {
		return out, nil
	}
	g := h.pipeline.Graph.graph
	l := g.Limits
	p := &checkpointPipelineRecipe{Edges: g.Edges, Order: h.pipeline.Graph.StageOrder(), NeedsRebind: true,
		Limits: checkpointRecipeLimits{uint64(l.MaxStages), uint64(l.MaxEdges), uint64(l.MaxDepth), uint64(l.MaxFanOut), uint64(l.MaxIDBytes), uint64(l.MaxResponsibilityBytes), uint64(l.MaxValueBytes), uint64(l.MaxSchemaBytes), uint64(l.MaxSchemaDepth), uint64(l.MaxDescriptorBytes), uint64(l.MaxHistory), uint64(l.MaxAttempts), uint64(l.MaxWorkers), int64(l.CallbackTimeout)}}
	out.Pipeline = p
	var err error
	p.Input, err = checkpointRecipeProjectContract(c, g.Input)
	if err != nil {
		return nil, err
	}
	for _, s := range g.Stages {
		row := checkpointRecipeStage{ID: s.ID, Participant: s.Participant, Dependencies: s.Dependencies, InputMode: s.Input.Mode, IncludeRoot: s.Input.IncludeRoot, Sources: s.Input.Sources, Branch: checkpointRecipeBranch{s.Branch.Mode, uint64(s.Branch.MaxSelected), s.Branch.Empty, s.Branch.OnError}}
		row.Responsibility, err = checkpointProjectText(c, "work_messages", s.Responsibility, nil, true, true)
		if err != nil {
			return nil, err
		}
		row.Input, err = checkpointRecipeProjectContract(c, s.Input.Output)
		if err != nil {
			return nil, err
		}
		row.Output, err = checkpointRecipeProjectContract(c, s.Output)
		if err != nil {
			return nil, err
		}
		if j := s.Join; j != nil {
			row.Join = &checkpointRecipeJoin{j.Mode, j.Unselected, j.Failure, j.PartialData, j.Empty, j.Unsatisfied, uint64(j.MinimumSuccessful), j.Required, j.Unused}
		}
		p.Stages = append(p.Stages, row)
	}
	return out, nil
}

func checkpointRecipeContents(v *checkpointInstalledRecipes) []checkpointContentValue {
	if v == nil || v.Pipeline == nil {
		return nil
	}
	p := v.Pipeline
	out := []checkpointContentValue{p.Input.Schema}
	for _, s := range p.Stages {
		out = append(out, s.Responsibility, s.Input.Schema, s.Output.Schema)
	}
	return out
}

// Reconstruction below is validation only. Placeholder callbacks and omitted
// schemas stay in this validation call chain and never install authority.
func checkpointRecipeContractValue(v checkpointRecipeContract) (PipelineValueContract, bool) {
	if !checkpointOwnerCounts(v.MaxBytes) || v.MaxBytes == 0 || v.Schema.Category != "work_messages" {
		return PipelineValueContract{}, false
	}
	out := PipelineValueContract{Kind: v.Kind, MaxBytes: int(v.MaxBytes), AllowEmpty: v.AllowEmpty}
	switch v.Kind {
	case PipelineText:
		if v.Schema.State != "absent" {
			return out, false
		}
	case PipelineStructured:
		if v.Schema.State == "omitted" {
			out.Schema = map[string]any{}
		} else if v.Schema.State == "included" && v.Schema.Text != nil {
			decoder := json.NewDecoder(strings.NewReader(*v.Schema.Text))
			decoder.UseNumber()
			if decoder.Decode(&out.Schema) != nil || out.Schema == nil {
				return out, false
			}
			raw, err := json.Marshal(out.Schema)
			if err != nil || string(raw) != *v.Schema.Text {
				return out, false
			}
		} else {
			return out, false
		}
	default:
		return out, false
	}
	return out, true
}
func checkpointRecipeGraph(p *checkpointPipelineRecipe) (*CompiledPipelineGraph, bool) {
	l := p.Limits
	if !p.NeedsRebind || l.CallbackTimeout < 0 || !checkpointOwnerCounts(l.Stages, l.Edges, l.Depth, l.FanOut, l.IDBytes, l.ResponsibilityBytes, l.ValueBytes, l.SchemaBytes, l.SchemaDepth, l.DescriptorBytes, l.History, l.Attempts, l.Workers) {
		return nil, false
	}
	g := PipelineGraph{Limits: PipelineGraphLimits{int(l.Stages), int(l.Edges), int(l.Depth), int(l.FanOut), int(l.IDBytes), int(l.ResponsibilityBytes), int(l.ValueBytes), int(l.SchemaBytes), int(l.SchemaDepth), int(l.DescriptorBytes), int(l.History), int(l.Attempts), int(l.Workers), time.Duration(l.CallbackTimeout)}}
	var ok bool
	g.Input, ok = checkpointRecipeContractValue(p.Input)
	if !ok {
		return nil, false
	}
	for _, s := range p.Stages {
		if s.Responsibility.Category != "work_messages" || !checkpointOneOf(s.Responsibility.State, "included", "omitted") || !checkpointOwnerCounts(s.Branch.MaxSelected) {
			return nil, false
		}
		responsibility := "x"
		if s.Responsibility.Text != nil {
			responsibility = *s.Responsibility.Text
		}
		row := PipelineStage{ID: s.ID, Participant: s.Participant, Responsibility: responsibility, Dependencies: s.Dependencies,
			Input:  PipelineInputTransform{Mode: s.InputMode, IncludeRoot: s.IncludeRoot, Sources: s.Sources},
			Branch: PipelineBranchPolicy{Mode: s.Branch.Mode, MaxSelected: int(s.Branch.MaxSelected), Empty: s.Branch.Empty, OnError: s.Branch.OnError}}
		row.Input.Output, ok = checkpointRecipeContractValue(s.Input)
		if !ok {
			return nil, false
		}
		row.Output, ok = checkpointRecipeContractValue(s.Output)
		if !ok {
			return nil, false
		}
		if s.InputMode == PipelineTransform {
			row.Input.Apply = func(context.Context, PipelineTransformInput) (PipelineValue, error) { return PipelineValue{}, nil }
		}
		if s.Branch.Mode == PipelineBranchSelect {
			row.Branch.Select = func(context.Context, PipelineBranchInput) ([]string, error) { return nil, nil }
		}
		if j := s.Join; j != nil {
			if !checkpointOwnerCounts(j.MinimumSuccessful) {
				return nil, false
			}
			row.Join = &PipelineJoinPolicy{Mode: j.Mode, Unselected: j.Unselected, Failure: j.Failure, PartialData: j.PartialData, Empty: j.Empty, Unsatisfied: j.Unsatisfied, MinimumSuccessful: int(j.MinimumSuccessful), Required: j.Required, Unused: j.Unused}
			if j.Mode == PipelinePartial {
				row.Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) { return nil, nil }
			}
		}
		g.Stages = append(g.Stages, row)
	}
	g.Edges = p.Edges
	compiled, err := CompilePipelineGraph(g)
	return compiled, err == nil && reflect.DeepEqual(compiled.graph.Limits, g.Limits) && reflect.DeepEqual(compiled.StageOrder(), p.Order)
}

func checkpointRecipesValid(c checkpointOwnerConfiguration) bool {
	v := c.Recipes
	if v == nil {
		return true
	}
	if v.Room == nil || !checkpointRevisionValid(v.Revision) || v.Connection != nil && v.Pipeline != nil {
		return false
	}
	capacity := func(kind string) int {
		for _, row := range c.Capacities {
			if row.Kind == kind && checkpointOwnerCounts(row.Value) {
				return int(row.Value)
			}
		}
		return 0
	}
	r := v.Room
	if !checkpointOwnerCounts(r.MaxAdmittedWork) || r.MaxElapsed < 0 || uint64(capacity("room.admitted_work")) != r.MaxAdmittedWork {
		return false
	}
	elapsedPresent := false
	for _, row := range c.Timeouts {
		if row.Kind == "room.elapsed" {
			elapsedPresent = row.Nanoseconds == r.MaxElapsed
		}
	}
	if !elapsedPresent {
		return false
	}
	options := CollaborationOptions{MaxParticipants: capacity("participants"), MaxWork: capacity("work.history"), Peers: &PeerOptions{MaxRecipients: capacity("peer.recipients")}}
	if options.MaxParticipants == 0 || options.MaxWork == 0 {
		return false
	}
	if conn := v.Connection; conn != nil {
		if len(conn.Participants) != 2 {
			return false
		}
		options.Connection = &CollaborationConnectionOptions{Participants: [2]string{conn.Participants[0], conn.Participants[1]}}
		if q := conn.Review; q != nil {
			if !checkpointOwnerCounts(q.MaxRevisions, q.MaxArtifactBytes, q.MaxReviewBytes, q.MaxGuidanceBytes) || q.MaxArtifactBytes == 0 || q.MaxReviewBytes == 0 || q.MaxGuidanceBytes == 0 || !checkpointOneOf(q.Exhaustion, "cancel", "await_policy") {
				return false
			}
			repairCap := uint64(3)
			for _, bound := range c.Capacities {
				if bound.Kind == "coordinator.repairs" {
					repairCap = bound.Value
				}
			}
			for _, bound := range c.Capacities {
				if bound.Kind == "limits.repairs_per_root" && bound.Value < repairCap {
					repairCap = bound.Value
				}
			}
			if q.MaxRevisions > repairCap || q.MaxArtifactBytes > uint64(capacity("peer.bytes")) || q.MaxReviewBytes > uint64(capacity("peer.bytes")) || q.MaxGuidanceBytes > uint64(capacity("peer.bytes")) {
				return false
			}
			n := int(q.MaxRevisions)
			options.Connection.ReviewRevise = &ReviewReviseOptions{q.Author, q.Reviewer, &n, int(q.MaxArtifactBytes), int(q.MaxReviewBytes), int(q.MaxGuidanceBytes), q.Exhaustion}
		}
		if normalizeConnectionOptions(&options) != nil || normalizeRoomOptions(&options) != nil || !reflect.DeepEqual(options.Room.Required, r.Required) || len(r.Groups) != 0 {
			return false
		}
	}
	options.Room = &CollaborationRoomOptions{Required: r.Required, Groups: r.Groups, MaxAdmittedWork: int(r.MaxAdmittedWork), MaxElapsed: time.Duration(r.MaxElapsed)}
	if normalizeRoomOptions(&options) != nil || !reflect.DeepEqual(options.Room.Required, r.Required) || !reflect.DeepEqual(options.Room.Groups, r.Groups) {
		return false
	}
	var graph *CompiledPipelineGraph
	if p := v.Pipeline; p != nil {
		compiled, ok := checkpointRecipeGraph(p)
		if !ok {
			return false
		}
		graph = compiled
		aliases := map[string]bool{}
		for _, s := range compiled.graph.Stages {
			aliases[s.Participant] = true
		}
		if len(aliases) != len(r.Required) || len(r.Groups) != 0 {
			return false
		}
		for _, row := range r.Required {
			if !aliases[row.Participant] || !reflect.DeepEqual(row.Operations, []string{"coordinate", "participant", "peer", "work"}) {
				return false
			}
		}
	}
	required := checkpointRecipePolicyKinds(v.Connection != nil && v.Connection.Review != nil, graph != nil, graph)
	for _, q := range c.Requirements {
		if checkpointOneOf(q.Kind, "pipeline_status", "pipeline_transform", "pipeline_branch", "pipeline_join", "review_revise") && !required[q.Kind] {
			return false
		}
		if required[q.Kind] {
			delete(required, q.Kind)
		}
	}
	for _, present := range required {
		if present {
			return false
		}
	}
	return true
}
