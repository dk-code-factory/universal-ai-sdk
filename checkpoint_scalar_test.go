package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func scalarConfiguration(t *testing.T, c checkpointContentConfiguration) checkpointContentConfiguration {
	t.Helper()
	out, err := c.normalized()
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func scalarJSON(t *testing.T, v any) []byte {
	t.Helper()
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func scalarContentValid(t *testing.T, c checkpointContentConfiguration, v checkpointContentValue, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if err = checkpointValidateContent(c, v); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointScalarContentOffDoesNotInspectOrRetainPayloads(t *testing.T) {
	t.Parallel()
	c := scalarConfiguration(t, checkpointContentConfiguration{})
	for _, category := range []string{"work_messages", "reports", "handoff"} {
		secret := category + "_PROMPT_TOOL_ARTIFACT_URI_PREVIEW_SECRET"
		v, err := checkpointProjectText(c, category, secret, json.RawMessage{0xff, '{'}, true, true)
		scalarContentValid(t, c, v, err)
		if v.State != "omitted" || v.Text != nil || v.Structured != nil || v.FieldsOmitted {
			t.Fatal(v)
		}
		other, err := checkpointProjectText(c, category, strings.Repeat("x", 100000), nil, true, true)
		scalarContentValid(t, c, other, err)
		encoded := scalarJSON(t, v)
		if !bytes.Equal(encoded, scalarJSON(t, other)) {
			t.Fatal("omission exposed source differences")
		}
		for _, forbidden := range []string{secret, checkpointDigest([]byte(secret)), "length", "preview", "hash", "structured", "text"} {
			if bytes.Contains(encoded, []byte(forbidden)) {
				t.Fatal("omitted evidence retained", forbidden)
			}
		}
		for _, tc := range []struct {
			present, approved bool
			state             string
		}{{false, true, "absent"}, {true, false, "not_approved"}} {
			value, err := checkpointProjectText(c, category, secret, json.RawMessage{0xff}, tc.present, tc.approved)
			scalarContentValid(t, c, value, err)
			if value.State != tc.state {
				t.Fatal(value)
			}
		}
	}
	metadata, err := checkpointProjectMetadata(c, map[string]string{"EXCLUDED_METADATA_SECRET": string([]byte{0xff})}, true)
	scalarContentValid(t, c, metadata, err)
	if metadata.State != "omitted" || bytes.Contains(scalarJSON(t, metadata), []byte("SECRET")) {
		t.Fatal(metadata)
	}
	if _, err = checkpointProjectText(c, "private.native", "secret", nil, true, true); !errors.Is(err, errCheckpointUnsupported) {
		t.Fatal(err)
	}
}

func TestCheckpointScalarOptInApprovalAndIndependentCopies(t *testing.T) {
	t.Parallel()
	input := checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata", "reports"}, MetadataKeys: []string{"allowed"}}}
	c := scalarConfiguration(t, input)
	input.Policy.Categories[1], input.Policy.MetadataKeys[0] = "work_messages", "hidden"
	if c.Policy.Categories[1] != "reports" || c.Policy.MetadataKeys[0] != "allowed" {
		t.Fatal("configuration aliases caller slices")
	}
	raw := json.RawMessage(`{ "ok": 1 }`)
	v, err := checkpointProjectText(c, "reports", "approved", raw, true, true)
	scalarContentValid(t, c, v, err)
	if *v.Text != "approved" || string(v.Structured) != `{"ok":1}` {
		t.Fatal(v)
	}
	raw[3] = 'X'
	if string(v.Structured) != `{"ok":1}` {
		t.Fatal("projection retained source JSON")
	}
	sourceAfterMutation := append([]byte(nil), raw...)
	v.Structured[2] = 'Y'
	if !bytes.Equal(raw, sourceAfterMutation) {
		t.Fatal("projection mutation changed source")
	}
	blocked, err := checkpointProjectText(c, "reports", "denied", json.RawMessage{0xff}, true, false)
	scalarContentValid(t, c, blocked, err)
	if blocked.State != "not_approved" || blocked.Text != nil {
		t.Fatal(blocked)
	}
	omitted, err := checkpointProjectText(c, "work_messages", "prompt", nil, true, true)
	scalarContentValid(t, c, omitted, err)
	if omitted.State != "omitted" {
		t.Fatal(omitted)
	}
	for _, category := range []string{"work_messages", "reports", "handoff"} {
		one := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{category}}})
		value, err := checkpointProjectText(one, category, "selected", nil, true, true)
		scalarContentValid(t, one, value, err)
		if value.State != "included" || *value.Text != "selected" {
			t.Fatal(value)
		}
	}
}

func TestCheckpointScalarMetadataUsesExactAllowlist(t *testing.T) {
	t.Parallel()
	c := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"allowed"}}})
	values := map[string]string{"allowed": "kept", "allowed.extra": "secret", "Allowed": "secret", `\u0061llowed`: "secret", "hidden": string([]byte{0xff})}
	v, err := checkpointProjectMetadata(c, values, true)
	scalarContentValid(t, c, v, err)
	if len(v.Metadata) != 1 || v.Metadata[0].Key != "allowed" || v.Metadata[0].Value != "kept" || !v.FieldsOmitted {
		t.Fatal(v)
	}
	values["allowed"] = "changed"
	if v.Metadata[0].Value != "kept" {
		t.Fatal("metadata aliases source")
	}
	v.Metadata[0].Value = "returned mutation"
	if values["allowed"] != "changed" {
		t.Fatal("metadata mutation changed source")
	}
	selected, err := checkpointProjectMetadata(c, map[string]string{"hidden": strings.Repeat("x", 100000)}, true)
	scalarContentValid(t, c, selected, err)
	if selected.State != "included" || !selected.FieldsOmitted || len(selected.Metadata) != 0 {
		t.Fatal(selected)
	}
	empty, err := checkpointProjectMetadata(c, nil, true)
	scalarContentValid(t, c, empty, err)
	if empty.State != "absent" || empty.FieldsOmitted {
		t.Fatal(empty)
	}
	blocked, err := checkpointProjectMetadata(c, values, false)
	scalarContentValid(t, c, blocked, err)
	if blocked.State != "not_approved" || len(blocked.Metadata) != 0 {
		t.Fatal(blocked)
	}
}

func TestCheckpointScalarOptedContentBounds(t *testing.T) {
	t.Parallel()
	c := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"reports"}}, Reports: checkpointContentBounds{MaxBytes: 8, MaxFields: 8, MaxDepth: 2}})
	for _, tc := range []struct {
		text, raw string
		good      bool
	}{
		{"12345678", "", true}, {"123456789", "", false}, {"x", `{"a":1}`, true}, {"xx", `{"a":1}`, false},
		{"", `[[0]]`, true}, {"", `[[[0]]]`, false}, {string([]byte{0xff}), "", false}, {"", `1e400`, false},
	} {
		v, err := checkpointProjectText(c, "reports", tc.text, json.RawMessage(tc.raw), true, true)
		if tc.good {
			scalarContentValid(t, c, v, err)
		} else if err == nil {
			t.Fatal("invalid selected content accepted", tc)
		}
	}
	wide := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"reports"}}, Reports: checkpointContentBounds{MaxBytes: 128, MaxFields: 2}})
	for _, raw := range []string{`{"a":1,"\u0061":2}`, `[0,1]`, `{"a":1} {"b":2}`} {
		if _, err := checkpointProjectText(wide, "reports", "", json.RawMessage(raw), true, true); err == nil {
			t.Fatal("invalid structure accepted", raw)
		}
	}
	message := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"work_messages"}}})
	if _, err := checkpointProjectText(message, "work_messages", "", json.RawMessage(`{}`), true, true); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
	meta := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"a", "b"}}, Metadata: checkpointContentBounds{MaxBytes: 3, MaxFields: 1}})
	v, err := checkpointProjectMetadata(meta, map[string]string{"a": "12"}, true)
	scalarContentValid(t, meta, v, err)
	for _, values := range []map[string]string{{"a": "123"}, {"a": "1", "b": ""}, {"a": string([]byte{0xff})}} {
		if _, err = checkpointProjectMetadata(meta, values, true); !errors.Is(err, errCheckpointLimit) {
			t.Fatal("metadata bound ignored", err)
		}
	}
}

func TestCheckpointScalarRejectsInvalidConfigurationAndForgedValues(t *testing.T) {
	t.Parallel()
	for _, c := range []checkpointContentConfiguration{
		{Policy: checkpointContentPolicy{Categories: []string{"private"}}},
		{Policy: checkpointContentPolicy{Categories: []string{"reports", "reports"}}},
		{Policy: checkpointContentPolicy{Categories: []string{"reports", "metadata"}}},
		{Policy: checkpointContentPolicy{MetadataKeys: []string{"a"}}},
		{Policy: checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"a", "a"}}},
		{Policy: checkpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"b", "a"}}},
		{Reports: checkpointContentBounds{MaxBytes: 16<<20 + 1}}, {Metadata: checkpointContentBounds{MaxFields: 65537}}, {Handoff: checkpointContentBounds{MaxDepth: 65}},
	} {
		if _, err := c.normalized(); err == nil {
			t.Fatal("invalid configuration accepted", c)
		}
	}
	defaults := scalarConfiguration(t, checkpointContentConfiguration{})
	if defaults.Reports != (checkpointContentBounds{MaxBytes: 64 << 10, MaxFields: 256, MaxDepth: 16}) {
		t.Fatal(defaults)
	}
	scalarConfiguration(t, checkpointContentConfiguration{Reports: checkpointContentBounds{MaxBytes: 16 << 20, MaxFields: 65536, MaxDepth: 64}})
	c := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata", "reports"}, MetadataKeys: []string{"a", "b"}}})
	text := "payload"
	for _, v := range []checkpointContentValue{
		{Category: "private", State: "omitted"}, {Category: "reports", State: "unknown"},
		{Category: "reports", State: "omitted", Text: &text}, {Category: "reports", State: "absent", FieldsOmitted: true},
		{Category: "reports", State: "not_approved", Structured: json.RawMessage(`{}`)},
		{Category: "metadata", State: "omitted", Metadata: []checkpointMetadataValue{{"a", "x"}}},
		{Category: "work_messages", State: "included", Text: &text}, {Category: "reports", State: "included"},
		{Category: "metadata", State: "included", Text: &text},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"hidden", "x"}}},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"b", "x"}, {"a", "x"}}},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"a", "x"}, {"a", "x"}}},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"a", string([]byte{0xff})}}},
	} {
		if err := checkpointValidateContent(c, v); err == nil {
			t.Fatal("forged content accepted", v)
		}
	}
}

type scalarHostileError []string

func (scalarHostileError) Error() string { panic("Error inspected") }
func (scalarHostileError) Is(error) bool { panic("Is inspected") }
func (scalarHostileError) Unwrap() error { panic("Unwrap inspected") }

func TestCheckpointScalarErrorsAreSafeKnownOrUnknownEvidence(t *testing.T) {
	t.Parallel()
	for _, kind := range []ErrorKind{ErrNativeFailure, ErrAuthenticationRequired, ErrUnsupportedFeature, ErrUnavailable, ErrModelUnavailable, ErrProtocolFailure, ErrConversationLost, ErrBackpressure, ErrOwnershipConflict, ErrInterrupted, ErrBudgetExhausted, ErrBudgetUnknownCost} {
		if out := checkpointClassifyError(kind); !out.valid() || out.Category != string(kind) {
			t.Fatal(out)
		}
	}
	for _, tc := range []struct {
		input                                  error
		category, cancellation, infrastructure string
	}{
		{nil, "none", "", ""}, {context.Canceled, "cancelled", "cancelled", ""}, {context.DeadlineExceeded, "deadline", "deadline", ""},
		{scalarHostileError{"credential-secret"}, "external_error", "", ""}, {errors.Join(scalarHostileError{}, context.Canceled), "external_error", "", ""},
		{errors.New("credential-secret"), "external_error", "", ""}, {ErrorKind("credential-secret"), "external_error", "", ""}, {(*Error)(nil), "external_error", "", ""}, {(*checkpointError)(nil), "external_error", "", ""}, {(*CollaborationLimitError)(nil), "external_error", "", ""},
		{&Error{Kind: ErrUnavailable, Operation: "credential-secret", message: "credential-secret", cause: context.Canceled}, "unavailable", "cancelled", ""},
		{&Error{Kind: ErrInterrupted, cause: context.DeadlineExceeded}, "interrupted", "deadline", ""},
		{&Error{Kind: ErrUnavailable, cause: scalarHostileError{}}, "unavailable", "", ""},
		{&CollaborationLimitError{}, "backpressure", "", "collaboration_limit"},
		{checkpointFailure(errCheckpointLimit, "credential-secret", context.Canceled), "storage_error", "cancelled", "bounds"},
		{checkpointFailure(errCheckpointConflict, "credential-secret", nil), "storage_error", "", "conflict"},
		{checkpointFailure(errCheckpointClosed, "credential-secret", nil), "storage_error", "", "closed"},
		{checkpointFailure(errCheckpointIO, "credential-secret", context.DeadlineExceeded), "storage_error", "deadline", "storage_io"},
	} {
		out := checkpointClassifyError(tc.input)
		if !out.valid() || out.Category != tc.category || out.Cancellation != tc.cancellation || out.Infrastructure != tc.infrastructure {
			t.Fatal(out, tc.category)
		}
		if bytes.Contains(scalarJSON(t, out), []byte("credential-secret")) {
			t.Fatal("error source retained")
		}
	}
	for _, invalid := range []checkpointSafeError{{Category: "secret"}, {Category: "none", Cancellation: "cancelled"}, {Category: "external_error", Cancellation: "secret"}, {Category: "external_error", Infrastructure: "secret"}} {
		if invalid.valid() {
			t.Fatal(invalid)
		}
	}
}

func TestCheckpointScalarTimestampsDiscardZoneAndRejectInvalidValues(t *testing.T) {
	t.Parallel()
	if v, err := checkpointTime(time.Time{}); err != nil || v.Present || !v.valid() {
		t.Fatal(v, err)
	}
	for _, tm := range []time.Time{time.Unix(-62135596800, 1), time.Unix(253402300799, 999999999), time.Date(2030, 1, 2, 3, 4, 5, 123456789, time.FixedZone("private-zone", 3600))} {
		v, err := checkpointTime(tm)
		if err != nil || !v.valid() || !v.Present || v.Seconds != tm.Unix() || v.Nanoseconds != uint32(tm.Nanosecond()) {
			t.Fatal(v, err)
		}
		utc, err := checkpointTime(tm.UTC())
		if err != nil || v != utc || bytes.Contains(scalarJSON(t, v), []byte("private-zone")) {
			t.Fatal(v, utc, err)
		}
	}
	for _, tm := range []time.Time{time.Unix(-62135596801, 0), time.Unix(253402300800, 0)} {
		if _, err := checkpointTime(tm); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal(err)
		}
	}
	for _, v := range []checkpointTimestamp{{Seconds: 1}, {Nanoseconds: 1}, {Present: true, Seconds: -62135596801}, {Present: true, Seconds: 253402300800}, {Present: true, Nanoseconds: 1000000000}} {
		if v.valid() {
			t.Fatal(v)
		}
	}
}

func TestCheckpointScalarImportedContentCannotBypassFiniteBounds(t *testing.T) {
	t.Parallel()
	c := scalarConfiguration(t, checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata", "reports"}, MetadataKeys: []string{"a", "b"}}, Reports: checkpointContentBounds{MaxBytes: 8, MaxFields: 2, MaxDepth: 2}, Metadata: checkpointContentBounds{MaxBytes: 3, MaxFields: 1}})
	tooLong, invalidUTF8, empty := "123456789", string([]byte{0xff}), ""
	for _, v := range []checkpointContentValue{
		{Category: "reports", State: "included", Text: &tooLong},
		{Category: "reports", State: "included", Text: &invalidUTF8},
		{Category: "reports", State: "included", Text: &empty, Structured: json.RawMessage(`[0,1]`)},
		{Category: "reports", State: "included", Text: &empty, Structured: json.RawMessage(`[[[0]]]`)},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"a", "123"}}},
		{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"a", ""}, {"b", ""}}},
	} {
		if err := checkpointValidateContent(c, v); err == nil {
			t.Fatal("imported content bypassed bounds", v)
		}
	}
}
