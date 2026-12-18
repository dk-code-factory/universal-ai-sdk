package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCheckpointRecipesDecodeAllocationBudget(t *testing.T) {
	t.Parallel()
	d := documentFixture(t, 4)
	candidate, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
	if err != nil {
		t.Fatal(err)
	}
	makeRow := func(n int) string {
		return `{"policy":{"configuration":{"recipes":{"pipeline":{"stages":[` + strings.Repeat("{},", n-1) + `{}]}}}}}`
	}
	row := makeRow(100)
	boundedRow := makeRow(4096 / int(reflect.TypeOf(checkpointRecipeStage{}).Size()))
	for _, payload := range []string{
		`{"records":[` + row + `]}`,
		`{"journal":{"records":[{"changes":[{"before":` + row + `}]}]}}`,
		`{"journal":{"records":[{"changes":[{"after":` + row + `}]}]}}`,
		`{"records":[` + boundedRow + `],"journal":{"records":[{"changes":[{"before":` + boundedRow + `}]}]}}`,
	} {
		e := candidate.envelope
		e.Payload, e.Header.Records = json.RawMessage(payload), 1
		raw := documentResign(t, e)
		if err := checkpointScanEnvelopeJSON(raw, documentCodec(t, checkpointReadLimits{}).limits); err != nil || len(raw) >= 4096 {
			t.Fatal("fixture must pass generic bounds", err, len(raw))
		}
		_, err := ReadCheckpoint(bytes.NewReader(raw), CheckpointReadLimits{MaxBytes: 4096, MaxStringBytes: 4096})
		var failure *CheckpointError
		if !errors.Is(err, ErrCheckpointLimit) || !errors.As(err, &failure) || failure.Operation() != "json_shape_allocation" {
			t.Fatal("recipe allocation must be rejected before typed decode", err)
		}
	}
}

func TestCheckpointRecipesAllocationShapeBoundaries(t *testing.T) {
	t.Parallel()
	shape := checkpointRecipeDecodeShape(reflect.TypeOf(checkpointInstalledRecipes{}))
	l, _ := (checkpointReadLimits{}).normalized()
	raw := []byte(`{"pipeline":{"stages":[{},{}]}}`)
	l.MaxBytes = int64(2 * reflect.TypeOf(checkpointRecipeStage{}).Size())
	if err := checkpointScanJSONShape(raw, l, shape); err != nil {
		t.Fatal("exact descriptor storage ceiling", err)
	}
	l.MaxBytes--
	if err := checkpointScanJSONShape(raw, l, shape); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("descriptor storage ceiling exceeded", err)
	}
	for _, empty := range []string{`{"pipeline":{"stages":[]}}`, `{"pipeline":{"stages":null}}`} {
		if err := checkpointScanJSONShape([]byte(empty), l, shape); err != nil {
			t.Fatal("empty collections allocate no elements", err)
		}
	}
	h, _ := recipePrepared(t, recipePipelineOptions(recipePipeline(t, true), &CheckpointJournalOptions{}))
	s, rows, _ := runtimeJournalState(t, h)
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint", StoreID: "store", Generation: 1, JournalFirst: 1}, OriginID: s.OriginID, CollaborationID: h.ID(), Features: checkpointDocumentFeatures(), Position: s.Position, Content: s.Options.Content, Lifecycle: *rows[2].Lifecycle, Records: rows, Journal: s}
	encoded := documentJSON(t, d)
	l.MaxBytes, l.MaxStringBytes = int64(len(encoded)), len(encoded)
	if _, err := checkpointDecodeDocument(encoded, l); err != nil {
		t.Fatal("complete canonical recipe at its byte ceiling", err)
	}
}

func recipePrepared(t *testing.T, o collaborationOptions) (*Collaboration, checkpointOwnerConfiguration) {
	t.Helper()
	if o.Journal == nil {
		o.Journal = &CheckpointJournalOptions{}
	}
	h, err := newPreparedCollaboration(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collabClose(t, h) })
	_, _, c := runtimeJournalState(t, h)
	return h, c
}
func recipeOptions() CollaborationOptions {
	return CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, Participants: &ParticipantOptions{}}
}
func recipeRow(c checkpointOwnerConfiguration) checkpointStateRecord {
	return checkpointStateRecord{Kind: "policy", ID: "owner-configuration", Version: 1, Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &c}}
}
func recipeClone(t *testing.T, c checkpointOwnerConfiguration) checkpointOwnerConfiguration {
	t.Helper()
	row, err := checkpointCopyData(recipeRow(c), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return *row.Policy.Configuration
}
func recipeValidateGenesis(t *testing.T, h *Collaboration) {
	t.Helper()
	s, rows, _ := runtimeJournalState(t, h)
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint", StoreID: "store", Generation: 1, JournalFirst: 1}, OriginID: s.OriginID, CollaborationID: h.ID(), Features: checkpointDocumentFeatures(), Position: s.Position, Content: s.Options.Content, Lifecycle: *rows[2].Lifecycle, Records: rows, Journal: s}
	if err := checkpointValidateDocument(d, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	if result, err := h.CaptureCheckpoint(context.Background()); result != nil || !errors.Is(err, ErrCheckpointUnsupported) {
		t.Fatal("prepared capture accepted", result, err)
	}
}

func TestCheckpointRecipesInstalledRoomAndConnection(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"room", "connection", "review"} {
		t.Run(kind, func(t *testing.T) {
			o := recipeOptions()
			if kind == "room" {
				o.Room = &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "b"}, {Participant: "a"}}, Groups: []PeerGroup{{Name: "reviewers", Participants: []string{"b"}}}, MaxAdmittedWork: 2, MaxElapsed: time.Minute}
			} else {
				o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"b", "a"}}
				if kind == "review" {
					zero := 0
					o.Connection.ReviewRevise = &ReviewReviseOptions{Author: "a", Reviewer: "b", MaxRevisions: &zero, Exhaustion: "await_policy"}
				}
			}
			h, c := recipePrepared(t, collaborationOptions{CollaborationOptions: o})
			r := c.Recipes
			if r == nil || r.Room == nil || r.Room.Required[0].Participant != "a" || r.Room.Required[1].Participant != "b" || !reflect.DeepEqual(r.Revision, checkpointProjectRevision(h.coordinatorRevisionLocked())) || c.ParticipantPolicyRevision != h.coordinator.participants.revision {
				t.Fatal("lost actual owner declaration", r)
			}
			if kind == "room" {
				if r.Room.MaxAdmittedWork != 2 || r.Room.MaxElapsed != int64(time.Minute) || r.Room.Groups[0].Name != "reviewers" || r.Connection != nil {
					t.Fatal(r)
				}
				o.Room.Required[0].Participant = "changed"
				o.Room.Groups[0].Participants[0] = "changed"
			} else {
				if !reflect.DeepEqual(r.Connection.Participants, []string{"b", "a"}) {
					t.Fatal("lost connection order", r.Connection)
				}
				q := r.Connection.Review
				if kind == "review" {
					if q == nil || q.Author != "a" || q.Reviewer != "b" || q.MaxRevisions != 0 || q.Exhaustion != "await_policy" || q.MaxArtifactBytes != 16<<10 || len(c.Requirements) != 1 || c.Requirements[0].Kind != "review_revise" || c.Requirements[0].Identity != "unknown" {
						t.Fatal(q, c.Requirements)
					}
					*o.Connection.ReviewRevise.MaxRevisions = 9
					known := &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "review_revise", HostID: "review-host", Version: "v2"}}}
					// Use the already normalized immutable options, not the mutated caller.
					knownOptions := recipeOptions()
					knownOptions.Connection = h.options.Connection
					_, explicit := recipePrepared(t, collaborationOptions{CollaborationOptions: knownOptions, Journal: known})
					if explicit.Requirements[0].Identity != "known" || explicit.Requirements[0].Version != "v2" {
						t.Fatal(explicit.Requirements)
					}
					missing := recipeClone(t, c)
					missing.Requirements = nil
					if checkpointValidateConfiguration(missing) {
						t.Fatal("missing installed review policy accepted")
					}
				} else if q != nil {
					t.Fatal("invented review recipe")
				}
				o.Connection.Participants[0] = "changed"
			}
			r.Room.Required[0].Operations[0] = "changed"
			_, _, again := runtimeJournalState(t, h)
			if again.Recipes.Room.Required[0].Operations[0] != "coordinate" || h.room.options.Required[0].Participant != "a" || again.Recipes.Room.Required[1].Participant != "b" {
				t.Fatal("caller or returned descriptor aliases owner")
			}
			recipeValidateGenesis(t, h)
		})
	}
}

func recipePipeline(t *testing.T, structured bool) *CompiledPipelineGraph {
	t.Helper()
	g := pipelineCompilerFixture()
	if structured {
		g = pipelineStructuredFixture(map[string]any{"type": "string", "description": "schema-secret", "default": json.Number("9007199254740993")})
	}
	g.Stages[0].Responsibility = "responsibility-secret"
	g.Stages[2].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineWaitDeadline, Select: func(context.Context, PipelineBranchInput) ([]string, error) { panic("checkpoint invoked branch") }}
	g.Stages[0].Join.Mode, g.Stages[0].Join.MinimumSuccessful, g.Stages[0].Join.Unused = PipelinePartial, 1, PipelineUnusedCancel
	g.Stages[0].Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) { panic("checkpoint invoked join") }
	compiled, err := CompilePipelineGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	return compiled
}
func recipePipelineOptions(g *CompiledPipelineGraph, j *CheckpointJournalOptions) collaborationOptions {
	return collaborationOptions{CollaborationOptions: recipeOptions(), Journal: j, Pipeline: &CollaborationPipelineOptions{Graph: g, StatusPolicy: func(context.Context, PipelineWorkReport, PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		panic("checkpoint invoked status policy")
	}}}
}
func TestCheckpointRecipesPipelinePrivacyAndPolicyIdentity(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "on"}[enabled], func(t *testing.T) {
			g := recipePipeline(t, true)
			j := &CheckpointJournalOptions{}
			kinds := []string{"pipeline_branch", "pipeline_join", "pipeline_status", "pipeline_transform"}
			if enabled {
				j.Content.Policy.Categories = []string{"work_messages"}
				for _, kind := range kinds {
					j.PolicyRequirements = append(j.PolicyRequirements, CheckpointPolicyRequirement{Kind: kind, HostID: "host-" + kind, Version: "v3"})
				}
			}
			h, c := recipePrepared(t, recipePipelineOptions(g, j))
			p := c.Recipes.Pipeline
			if !p.NeedsRebind || len(p.Stages) != 5 || p.Stages[0].ID != "join" || !reflect.DeepEqual(p.Stages[0].Dependencies, []string{"right-join", "left-join"}) || !reflect.DeepEqual(p.Order, []string{"root", "left", "right", "join", "spare"}) || p.Edges[0].ID != "left-join" || p.Stages[0].Join.MinimumSuccessful != 1 || p.Limits.History != uint64(g.graph.Limits.MaxHistory) {
				t.Fatal("lost graph declaration", p)
			}
			if len(c.Requirements) != len(kinds) {
				t.Fatal(c.Requirements)
			}
			for i, q := range c.Requirements {
				if q.Kind != kinds[i] || !q.NeedsRebind || enabled && (q.Identity != "known" || q.HostID != "host-"+q.Kind || q.Version != "v3") || !enabled && (q.Identity != "unknown" || q.HostID+q.Version != "") {
					t.Fatal("invented semantic version", q)
				}
				missing := recipeClone(t, c)
				missing.Requirements = append(missing.Requirements[:i], missing.Requirements[i+1:]...)
				if checkpointValidateConfiguration(missing) {
					t.Fatal("missing installed pipeline policy accepted", q.Kind)
				}
			}
			s, _, _ := runtimeJournalState(t, h)
			raw := documentJSON(t, s)
			if enabled && !bytes.Contains(raw, []byte("9007199254740993")) {
				t.Fatal("schema number changed")
			}
			for _, secret := range []string{"schema-secret", "responsibility-secret"} {
				if bytes.Contains(raw, []byte(secret)) != enabled {
					t.Fatal("content policy", secret, enabled)
				}
			}
			if enabled {
				j.PolicyRequirements[0].Version = "mutated"
			}
			p.Stages[0].Dependencies[0] = "mutated"
			p.Edges[0].From = "mutated"
			p.Order[0] = "mutated"
			p.Input.Schema.Text = nil
			_, _, again := runtimeJournalState(t, h)
			if again.Recipes.Pipeline.Stages[0].Dependencies[0] != "right-join" || g.graph.Edges[0].From != "left" || again.Recipes.Pipeline.Order[0] != "root" || enabled && again.Requirements[0].Version != "v3" {
				t.Fatal("copied declaration changed owner")
			}
			recipeValidateGenesis(t, h)
		})
	}
}

func TestCheckpointRecipesRejectForgedDeclarations(t *testing.T) {
	t.Parallel()
	h, c := recipePrepared(t, recipePipelineOptions(recipePipeline(t, false), nil))
	for name, edit := range map[string]func(*checkpointOwnerConfiguration){
		"edge identity":     func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.Edges[0].From = "missing" },
		"dependency":        func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.Stages[0].Dependencies[0] = "missing" },
		"topological order": func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.Order[0] = "join" },
		"policy omitted":    func(c *checkpointOwnerConfiguration) { c.Requirements = c.Requirements[1:] },
		"fake version":      func(c *checkpointOwnerConfiguration) { c.Requirements[0].Version = "invented" },
		"no rebind":         func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.NeedsRebind = false },
		"invalid revision":  func(c *checkpointOwnerConfiguration) { c.Recipes.Revision.Grants = "invented" },
		"room alias":        func(c *checkpointOwnerConfiguration) { c.Recipes.Room.Required[0].Participant = "missing" },
		"injected content": func(c *checkpointOwnerConfiguration) {
			x := "secret"
			c.Recipes.Pipeline.Stages[0].Responsibility.Text = &x
		},
		"invalid enum":          func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.Stages[0].Join.Unused = "invented" },
		"room elapsed mismatch": func(c *checkpointOwnerConfiguration) { c.Recipes.Room.MaxElapsed = 1 },
		"room scalar mismatch":  func(c *checkpointOwnerConfiguration) { c.Recipes.Room.MaxAdmittedWork = 1 },
		"zero normalized limit": func(c *checkpointOwnerConfiguration) { c.Recipes.Pipeline.Limits.Attempts = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			copy := recipeClone(t, c)
			edit(&copy)
			if err := checkpointValidateStateRecord(recipeRow(copy), h.journal.snapshot.Options.Content, checkpointReadLimits{}); err == nil {
				t.Fatal("forged descriptor accepted")
			}
		})
	}
	// An identity is never accepted for a callback that is not installed.
	o := recipePipelineOptions(recipePipeline(t, false), &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "review_revise", HostID: "host", Version: "v1"}}})
	if h, err := newPreparedCollaboration(context.Background(), o); h != nil || !errors.Is(err, ErrCheckpointInvalid) {
		if h != nil {
			_ = h.Close()
		}
		t.Fatal("uninstalled policy identity", h, err)
	}
}

func TestCheckpointRecipesBoundedGenesisAndOptInContent(t *testing.T) {
	t.Parallel()
	o := CollaborationOptions{Connection: &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b"}}}
	_, defaults := recipePrepared(t, collaborationOptions{CollaborationOptions: o})
	if defaults.Recipes.Connection.Review.MaxRevisions != 3 {
		t.Fatal("lost coordinator-absent default")
	}
	g := recipePipeline(t, false)
	// The same normalized runtime graph is valid without capture, but it cannot
	// be silently truncated into a journal record whose configured bound is small.
	plain := recipePipelineOptions(g, nil)
	plain.Journal = nil
	h, err := newPreparedCollaboration(context.Background(), plain)
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	for _, j := range []*CheckpointJournalOptions{
		{MaxRecordBytes: 4096},
		{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}, WorkMessages: CheckpointContentBounds{MaxBytes: 4}}},
	} {
		h, err := newPreparedCollaboration(context.Background(), recipePipelineOptions(g, j))
		if h != nil {
			_ = h.Close()
			t.Fatal("incomplete descriptor admitted")
		}
		if !errors.Is(err, ErrCheckpointLimit) {
			t.Fatal("lost bounded failure", err)
		}
	}
	// Content-off does not inspect omitted bytes, even under a tiny content bound.
	j := &CheckpointJournalOptions{Content: CheckpointJournalContent{WorkMessages: CheckpointContentBounds{MaxBytes: 1}}}
	_, c := recipePrepared(t, recipePipelineOptions(g, j))
	if c.Recipes.Pipeline.Stages[0].Responsibility.State != "omitted" {
		t.Fatal("lost omission")
	}
}

type checkpointRecipeTrap struct{ calls *int }

func (v checkpointRecipeTrap) MarshalJSON() ([]byte, error) { *v.calls++; return nil, v }
func (v checkpointRecipeTrap) Error() string                { *v.calls++; return "private serializer error" }

func TestCheckpointRecipeSchemaPreflight(t *testing.T) {
	t.Parallel()
	c, err := (checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"work_messages"}}}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 1024, Schema: map[string]any{"default": checkpointRecipeTrap{&calls}}}
	if _, err := checkpointRecipeProjectContract(c, contract); !errors.Is(err, ErrCheckpointLimit) || calls != 0 {
		t.Fatal("caller method invoked", calls, err)
	}
	off := c
	off.Policy.Categories = nil
	if row, err := checkpointRecipeProjectContract(off, contract); err != nil || row.Schema.State != "omitted" || calls != 0 {
		t.Fatal("content-off inspected schema", calls, err)
	}
	// Check exact escaped JSON bytes before allocating a whole encoded document.
	plain := map[string]any{"const": "<>&\u2028\n\"é", "number": json.Number("9007199254740993")}
	raw, err := json.Marshal(plain)
	if err != nil {
		t.Fatal(err)
	}
	b := checkpointContentBounds{MaxBytes: uint64(len(raw)), MaxFields: 3, MaxDepth: 1}
	if !checkpointRecipeSchemaFits(plain, b) {
		t.Fatal("exact finite schema rejected")
	}
	b.MaxBytes--
	if checkpointRecipeSchemaFits(plain, b) {
		t.Fatal("encoded schema byte limit ignored")
	}
	b.MaxBytes++
	b.MaxFields--
	if checkpointRecipeSchemaFits(plain, b) {
		t.Fatal("schema value count ignored")
	}
	nested := map[string]any{"allOf": []any{map[string]any{"type": "string"}}}
	if checkpointRecipeSchemaFits(nested, checkpointContentBounds{MaxBytes: 1024, MaxFields: 20, MaxDepth: 2}) {
		t.Fatal("schema depth ignored")
	}
	wide := make(map[string]any, 10000)
	for i := 0; i < 10000; i++ {
		wide[string(rune(i+32))] = nil
	}
	contract.Schema = wide
	c.WorkMessages.MaxFields = 2
	if _, err := checkpointRecipeProjectContract(c, contract); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("wide schema admitted", err)
	}
	// Reader content limits are checked before reconstructing an included schema.
	h, owner := recipePrepared(t, recipePipelineOptions(recipePipeline(t, true), nil))
	owner = recipeClone(t, owner)
	text := `{"allOf":[{"type":"string"}]}`
	owner.Recipes.Pipeline.Input.Schema = checkpointContentValue{Category: "work_messages", State: "included", Text: &text}
	limits := h.journal.snapshot.Options.Content
	limits.Policy.Categories = []string{"work_messages"}
	limits.WorkMessages.MaxDepth = 2
	if err := checkpointValidateStateRecord(recipeRow(owner), limits, checkpointReadLimits{}); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("reader schema bound ignored", err)
	}
	owner.Recipes.Pipeline.Input.Schema.Category = "metadata"
	if err := checkpointValidateStateRecord(recipeRow(owner), limits, checkpointReadLimits{}); err == nil {
		t.Fatal("schema category forged")
	}
}
