package agents

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

var checkpointRecordTestKinds = strings.Fields("participant work assignment proposal decision delivery metadata group grant report status physical fence effect dependency timer limit money policy profile lifecycle genesis allowance replacement")

func TestCheckpointRecordClosedVariantsAndReferences(t *testing.T) {
	t.Parallel()
	typ := reflect.TypeOf(checkpointStateRecord{})
	fields := map[string]int{}
	for i := 0; i < typ.NumField(); i++ {
		if typ.Field(i).Type.Kind() == reflect.Pointer {
			fields[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = i
		}
	}
	if len(fields) != len(checkpointRecordTestKinds) {
		t.Fatal("variant coverage changed")
	}
	for _, kind := range checkpointRecordTestKinds {
		t.Run(kind, func(t *testing.T) {
			i, ok := fields[kind]
			if !ok || !checkpointRecordKind(kind) || !checkpointReferenceValid(checkpointReference{kind, "original-id", 7}) {
				t.Fatal("missing reference target", kind)
			}
			r := checkpointStateRecord{Kind: kind, ID: "original-id", Version: 7}
			if checkpointRecordVariantValid(r) {
				t.Fatal("empty variant")
			}
			v := reflect.ValueOf(&r).Elem()
			v.Field(i).Set(reflect.New(typ.Field(i).Type.Elem()))
			if !checkpointRecordVariantValid(r) {
				t.Fatal("single variant rejected")
			}
			for _, other := range checkpointRecordTestKinds {
				if other == kind {
					continue
				}
				r.Kind = other
				if checkpointRecordVariantValid(r) {
					t.Fatal("kind mismatch accepted", other)
				}
				r.Kind = kind
				j := fields[other]
				v.Field(j).Set(reflect.New(typ.Field(j).Type.Elem()))
				if checkpointRecordVariantValid(r) {
					t.Fatal("two variants accepted", other)
				}
				v.Field(j).SetZero()
			}
			r.Kind = "unknown"
			if checkpointRecordVariantValid(r) {
				t.Fatal("unknown kind accepted")
			}
			for _, ref := range []checkpointReference{{kind, "", 1}, {kind, "id", 0}, {"unknown", "id", 1}, {kind, strings.Repeat("x", 257), 1}} {
				if checkpointReferenceValid(ref) {
					t.Fatal("invalid reference accepted", ref)
				}
			}
		})
	}
}

// Populate and later mutate every reachable field, including nested byte slices,
// policy configuration, money pointers, references and pipeline evidence.
func checkpointRecordTestFill(t *testing.T, v reflect.Value, changed bool) {
	t.Helper()
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		checkpointRecordTestFill(t, v.Elem(), changed)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).PkgPath != "" {
				t.Fatal("private field in inert schema")
			}
			checkpointRecordTestFill(t, v.Field(i), changed)
		}
	case reflect.Slice:
		if v.Len() == 0 {
			v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		}
		checkpointRecordTestFill(t, v.Index(0), changed)
	case reflect.String:
		v.SetString("original")
		if changed {
			v.SetString("changed")
		}
	case reflect.Bool:
		v.SetBool(changed)
	case reflect.Uint8, reflect.Uint32, reflect.Uint64:
		v.SetUint(17)
		if changed {
			v.SetUint(29)
		}
	case reflect.Int64:
		v.SetInt(-17)
		if changed {
			v.SetInt(-29)
		}
	case reflect.Float64:
		v.SetFloat(1.25)
		if changed {
			v.SetFloat(2.5)
		}
	default:
		t.Fatal("authority-bearing or unsupported schema field", v.Type())
	}
}

func TestCheckpointRecordCopiesDetachEveryVariant(t *testing.T) {
	t.Parallel()
	for _, kind := range checkpointRecordTestKinds {
		t.Run(kind, func(t *testing.T) {
			r := checkpointStateRecord{Kind: kind, ID: "original-id", Version: 7}
			frozen := checkpointStateRecord{Kind: kind, ID: "original-id", Version: 7}
			v := reflect.ValueOf(&r).Elem()
			want := reflect.ValueOf(&frozen).Elem()
			for i := 0; i < v.NumField(); i++ {
				if strings.Split(v.Type().Field(i).Tag.Get("json"), ",")[0] == kind {
					checkpointRecordTestFill(t, v.Field(i), false)
					checkpointRecordTestFill(t, want.Field(i), false)
				}
			}
			before, err := checkpointCopyData(r, 1<<20)
			if err != nil || !reflect.DeepEqual(before, r) || !checkpointRecordVariantValid(before) {
				t.Fatal("copy changed record", err)
			}
			for i := 0; i < v.NumField(); i++ {
				if v.Field(i).Kind() == reflect.Pointer && !v.Field(i).IsNil() {
					checkpointRecordTestFill(t, v.Field(i), true)
				}
			}
			if !reflect.DeepEqual(before, frozen) || reflect.DeepEqual(before, r) {
				t.Fatal("copy aliases source")
			}
		})
	}
}

func TestCheckpointRecordDocumentCopiesAndBounds(t *testing.T) {
	t.Parallel()
	var d, frozen checkpointStateDocument
	checkpointRecordTestFill(t, reflect.ValueOf(&d).Elem(), false)
	checkpointRecordTestFill(t, reflect.ValueOf(&frozen).Elem(), false)
	copy, err := checkpointCopyData(d, 1<<20)
	if err != nil || !reflect.DeepEqual(copy, d) {
		t.Fatal("document copy", err)
	}
	checkpointRecordTestFill(t, reflect.ValueOf(&d).Elem(), true)
	if !reflect.DeepEqual(copy, frozen) || reflect.DeepEqual(copy, d) {
		t.Fatal("document or journal retains source storage")
	}
	r := checkpointStateRecord{Kind: "group", Group: &checkpointGroupRecord{Participants: []string{}}}
	c, err := checkpointCopyData(r, 1<<20)
	if err != nil || c.Group.Participants == nil {
		t.Fatal("empty slice became nil", err)
	}
	for _, max := range []uint64{0, 1, 1<<30 + 1} {
		if _, err := checkpointCopyData(r, max); err == nil {
			t.Fatal("invalid copy bound", max)
		}
	}
	r.Group.Participants = []string{strings.Repeat("secret", 4096)}
	if out, err := checkpointCopyData(r, 1024); err == nil || out.Group != nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("oversize copy retained data", err)
	}
	r.Group.Participants = make([]string, 4096)
	if _, err := checkpointCopyData(r, 1024); err == nil {
		t.Fatal("slice storage not bounded")
	}
	j := checkpointJournalRecord{References: []checkpointReference{{"work", "original-work", 17}}}
	jc, err := checkpointCopyData(j, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	j.References[0].Version = 18
	if jc.References[0].Version != 17 {
		t.Fatal("journal reference aliases input")
	}
	if _, err := checkpointCopyData(checkpointJournalSnapshot{}, 1<<20); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointRecordJournalOptionsAreFiniteAndCopied(t *testing.T) {
	t.Parallel()
	o, err := (checkpointJournalOptions{}).normalized()
	if err != nil || o.MaxEntries != 16384 || o.MaxBytes != 32<<20 || o.MaxHistory != 65536 || o.MaxPhysical != 16384 || o.MaxReservations != 8192 || o.MaxRecordBytes != 64<<10 || o.MaxRecordHistory != 128 || o.MaxValidationBytes != 64<<30 {
		t.Fatal("finite defaults changed", o, err)
	}
	bad := []checkpointJournalOptions{{MaxEntries: 1<<20 + 1}, {MaxBytes: 1<<30 + 1}, {MaxHistory: 1<<24 + 1}, {MaxPhysical: 1<<20 + 1}, {MaxReservations: 1<<20 + 1}, {MaxValidationBytes: 1<<40 + 1}, {MaxRecordBytes: 1023}, {MaxBytes: 1024, MaxRecordBytes: 1025}, {MaxHistory: 1, MaxRecordHistory: 2}, {Content: checkpointContentConfiguration{Reports: checkpointContentBounds{MaxDepth: 65}}}, {PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "unknown", HostID: "id", Version: "v1"}}}}
	for _, in := range bad {
		if _, err := in.normalized(); err == nil {
			t.Fatal("unbounded options accepted", in)
		}
	}
	max := checkpointJournalOptions{MaxEntries: 1 << 20, MaxBytes: 1 << 30, MaxHistory: 1 << 24, MaxPhysical: 1 << 20, MaxReservations: 1 << 20, MaxValidationBytes: 1 << 40, MaxRecordBytes: 1 << 30, MaxRecordHistory: 1 << 24}
	if _, err := max.normalized(); err != nil {
		t.Fatal("hard bounds rejected", err)
	}
	in := checkpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{"status_policy", "host", "v1"}}, Content: checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"approved"}}}}
	got, err := in.normalized()
	if err != nil {
		t.Fatal(err)
	}
	in.PolicyRequirements[0].HostID = "changed"
	in.Content.Policy.Categories[0] = "reports"
	in.Content.Policy.MetadataKeys[0] = "changed"
	if got.PolicyRequirements[0].HostID != "host" || got.Content.Policy.Categories[0] != "metadata" || got.Content.Policy.MetadataKeys[0] != "approved" {
		t.Fatal("normalized options alias caller")
	}
	// Marshal only concrete data: unknown semantic validation is not certification.
	if _, err := json.Marshal(got); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointRecordCopyExactBudgetAndCausalWireFields(t *testing.T) {
	t.Parallel()
	r := checkpointStateRecord{Kind: "group", ID: "id", Version: 17, Group: &checkpointGroupRecord{Name: "g", Participants: []string{"p"}}}
	bytes := uint64(reflect.TypeOf(r).Size()+reflect.TypeOf(*r.Group).Size()+reflect.TypeOf("").Size()) + uint64(len(r.Kind)+len(r.ID)+len(r.Group.Name)+len(r.Group.Participants[0]))
	if _, err := checkpointCopyData(r, bytes); err != nil {
		t.Fatal("exact storage budget rejected", err)
	}
	if _, err := checkpointCopyData(r, bytes-1); err == nil {
		t.Fatal("one byte over budget accepted")
	}
	r = checkpointStateRecord{Kind: "proposal", ID: "original-proposal", Version: 19, Proposal: &checkpointProposalRecord{PipelineTargetStageID: "second-stage-same-alias", ProposalID: "original-proposal", WorkID: "original-work", AssignmentID: "original-assignment", Epoch: 23, Participant: "alias", AgentID: "original-agent", TaskID: "original-task", Revision: checkpointOwnerRevision{State: 29, Membership: 31}}}
	encoded, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var decoded checkpointStateRecord
	if err := json.Unmarshal(encoded, &decoded); err != nil || !reflect.DeepEqual(r, decoded) || !strings.Contains(string(encoded), `"pipelineTargetStageId":"second-stage-same-alias"`) {
		t.Fatal("causal identity lost in wire representation", err)
	}
}
