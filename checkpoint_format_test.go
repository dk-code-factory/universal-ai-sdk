package agents

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// This schema is a narrowly typed STORAGE TEST FIXTURE, not a collaboration
// projection. It cannot be selected from bytes or installed in production.
type checkpointTestPayload struct {
	CheckpointID    string               `json:"checkpointId"`
	StoreID         string               `json:"storeId"`
	CollaborationID string               `json:"collaborationId"`
	Position        checkpointPosition   `json:"position"`
	Origin          string               `json:"origin"`
	Work            []checkpointTestWork `json:"work"`
}
type checkpointTestWork struct {
	ID         string `json:"id"`
	Epoch      uint64 `json:"epoch"`
	TerminalID string `json:"terminalId"`
}

func checkpointTestSchema() checkpointPayloadSchema {
	return checkpointPayloadSchema{profile: "storage-test-fixture-v1", features: []string{"fixture_records"}, requiredFeatures: []string{"fixture_records"}, canonicalize: func(raw json.RawMessage, l checkpointReadLimits) (json.RawMessage, uint64, error) {
		var p checkpointTestPayload
		d := json.NewDecoder(bytes.NewReader(raw))
		d.DisallowUnknownFields()
		if d.Decode(&p) != nil || !checkpointLabel(p.CheckpointID) || !checkpointLabel(p.StoreID) || !checkpointLabel(p.CollaborationID) || !checkpointLabel(p.Origin) || uint64(len(p.Work)) > l.MaxRecords {
			return nil, 0, checkpointFailure(errCheckpointInvalid, "typed_fixture", nil)
		}
		ids, terminals := map[string]bool{}, map[string]bool{}
		for _, w := range p.Work {
			if !checkpointLabel(w.ID) || ids[w.ID] || w.Epoch == 0 || w.TerminalID != "" && (!checkpointLabel(w.TerminalID) || terminals[w.TerminalID]) {
				return nil, 0, checkpointFailure(errCheckpointInvalid, "typed_fixture_identity", nil)
			}
			ids[w.ID] = true
			if w.TerminalID != "" {
				terminals[w.TerminalID] = true
			}
		}
		b, err := json.Marshal(p)
		return b, uint64(len(p.Work)), err
	}, bind: func(h checkpointHeader, raw json.RawMessage, _ checkpointReadLimits) error {
		var p checkpointTestPayload
		if json.Unmarshal(raw, &p) != nil || p.CheckpointID != h.CheckpointID || p.StoreID != h.StoreID || p.CollaborationID != h.CollaborationID || p.Position != h.Position {
			return checkpointFailure(errCheckpointInvalid, "fixture_header_binding", nil)
		}
		return nil
	}}
}
func checkpointTestCodec(t *testing.T, l checkpointReadLimits) *checkpointCodec {
	t.Helper()
	c, err := newCheckpointCodec(checkpointTestSchema(), l)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func checkpointTestHeader(id string, revision uint64) checkpointHeader {
	return checkpointHeader{CheckpointID: id, StoreID: "store-1", CollaborationID: "collaboration-1", Generation: 1, Position: checkpointPosition{Revision: revision, JournalSequence: revision, PhysicalVersion: revision}, JournalFirst: 1, RequiredFeatures: []string{"fixture_records"}}
}
func checkpointTestBytes() []byte {
	return []byte(`{"checkpointId":"checkpoint-1","storeId":"store-1","collaborationId":"collaboration-1","position":{"revision":1,"journalSequence":1,"physicalVersion":1},"origin":"origin-1","work":[{"id":"work-1","epoch":1,"terminalId":"terminal-1"}]}`)
}
func checkpointTestCandidate(t *testing.T) *checkpointCandidate {
	t.Helper()
	c, err := checkpointTestCodec(t, checkpointReadLimits{}).encode(checkpointTestHeader("checkpoint-1", 1), checkpointTestBytes())
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func TestCheckpointFormatGolden(t *testing.T) {
	t.Parallel()
	candidate := checkpointTestCandidate(t)
	path := filepath.Join("testdata", "checkpoints", "storage-envelope-v1.json")
	if os.Getenv("UPDATE_CHECKPOINT_FIXTURES") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, candidate.bytes, 0600); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(golden, candidate.bytes) {
		t.Fatal("canonical envelope differs from versioned fixture")
	}
	decoded, err := checkpointTestCodec(t, checkpointReadLimits{}).decode(bytes.NewReader(golden))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.bytes, candidate.bytes) {
		t.Fatal("identity changed")
	}
	decoded.bytes[0] = '!'
	decoded.envelope.Payload[0] = '!'
	decoded.envelope.Header.RequiredFeatures[0] = "changed"
	if candidate.bytes[0] != '{' || candidate.envelope.Payload[0] != '{' || candidate.envelope.Header.RequiredFeatures[0] != "fixture_records" {
		t.Fatal("codec retained mutable caller storage")
	}
}
func TestCheckpointLexicalBoundsBeforeSchema(t *testing.T) {
	t.Parallel()
	l, _ := (checkpointReadLimits{MaxBytes: 4096, MaxStringBytes: 256, MaxDepth: 4, MaxValues: 32, MaxRecords: 16}).normalized()
	tests := []struct {
		name, raw string
		kind      error
	}{
		{"empty", "", errCheckpointCorrupt}, {"truncated", `{"a":`, errCheckpointCorrupt}, {"duplicate", `{"a":1,"a":2}`, errCheckpointCorrupt}, {"escaped-duplicate", `{"a":1,"\u0061":2}`, errCheckpointCorrupt},
		{"trailing", `{} true`, errCheckpointCorrupt}, {"trailing-comma", `[1,]`, errCheckpointCorrupt}, {"leading-zero", `01`, errCheckpointCorrupt}, {"number-overflow", `1e999`, errCheckpointCorrupt},
		{"surrogate", `"\ud800"`, errCheckpointCorrupt}, {"low-surrogate", `"\udc00"`, errCheckpointCorrupt}, {"wrong-pair", `"\ud800\u0001"`, errCheckpointCorrupt}, {"invalid-escape", `"\q"`, errCheckpointCorrupt}, {"control", "\"\x01\"", errCheckpointCorrupt},
		{"invalid-utf8", string([]byte{'"', 0xff, '"'}), errCheckpointCorrupt}, {"string", `"` + strings.Repeat("a", 257) + `"`, errCheckpointLimit}, {"depth", `[[[[[[]]]]]]`, errCheckpointLimit}, {"values", `[` + strings.Repeat("0,", 32) + `0]`, errCheckpointLimit},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			schema := checkpointTestSchema()
			schema.canonicalize = func(raw json.RawMessage, _ checkpointReadLimits) (json.RawMessage, uint64, error) {
				calls++
				return raw, 0, nil
			}
			codec, err := newCheckpointCodec(schema, l)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = codec.encode(checkpointTestHeader("checkpoint-1", 1), []byte(tc.raw)); !errors.Is(err, tc.kind) {
				t.Fatalf("expected %v: %v", tc.kind, err)
			}
			if calls != 0 {
				t.Fatal("invalid lexical input reached schema", calls)
			}
		})
	}
	for _, raw := range []string{`{"a":[true,false,null,-1.2e3]}`, `"\ud83d\ude00"`, `18446744073709551615`} {
		if err := checkpointScanJSON([]byte(raw), l); err != nil {
			t.Fatal(raw, err)
		}
	}
}
func checkpointTestAlter(t *testing.T, c *checkpointCodec, edit func(*checkpointEnvelope), resign bool) []byte {
	t.Helper()
	original := checkpointTestCandidate(t)
	var e checkpointEnvelope
	if json.Unmarshal(original.bytes, &e) != nil {
		t.Fatal("fixture")
	}
	edit(&e)
	// Recompute only the checksum/size to reach semantic validation, never call a
	// payload callback to manufacture a supposedly valid corrupt owner record.
	for i := 0; i < 20; i++ {
		b, _ := json.Marshal(e)
		n := uint64(len(b) + 1)
		if n == e.Header.ArtifactBytes {
			break
		}
		e.Header.ArtifactBytes = n
	}
	if resign {
		e.Integrity = checkpointDigest(checkpointInner(e))
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return append(b, '\n')
}
func TestCheckpointFormatRejectsIncompatibleAndCorruptData(t *testing.T) {
	t.Parallel()
	c := checkpointTestCodec(t, checkpointReadLimits{})
	cases := []struct {
		name   string
		edit   func(*checkpointEnvelope)
		resign bool
		kind   error
	}{
		{"major", func(e *checkpointEnvelope) { e.Header.Major = 2 }, true, errCheckpointUnsupported},
		{"minor", func(e *checkpointEnvelope) { e.Header.Minor = 1 }, true, errCheckpointUnsupported},
		{"reader", func(e *checkpointEnvelope) { e.Header.MinimumReader = 2 }, true, errCheckpointUnsupported},
		{"profile", func(e *checkpointEnvelope) { e.Header.Profile = "unknown-owner" }, true, errCheckpointUnsupported},
		{"required-owner", func(e *checkpointEnvelope) { e.Header.RequiredFeatures = []string{"h1_not_installed"} }, true, errCheckpointUnsupported},
		{"duplicate-feature", func(e *checkpointEnvelope) {
			e.Header.RequiredFeatures = []string{"fixture_records", "fixture_records"}
		}, true, errCheckpointInvalid},
		{"payload-digest", func(e *checkpointEnvelope) { e.Header.PayloadDigest = strings.Repeat("0", 64) }, true, errCheckpointCorrupt},
		{"header-integrity", func(e *checkpointEnvelope) { e.Header.Position.PhysicalVersion++ }, false, errCheckpointCorrupt},
		{"payload-count", func(e *checkpointEnvelope) { e.Header.Records++ }, true, errCheckpointCorrupt},
		{"payload-size", func(e *checkpointEnvelope) { e.Header.PayloadBytes++ }, true, errCheckpointCorrupt},
		{"parent", func(e *checkpointEnvelope) { e.Header.Generation = 2 }, true, errCheckpointInvalid},
		{"journal-range", func(e *checkpointEnvelope) { e.Header.JournalFirst = 2 }, true, errCheckpointInvalid},
		{"content", func(e *checkpointEnvelope) { e.Header.Content.Categories = []string{"all_private_native_state"} }, true, errCheckpointUnsupported},
		{"metadata-allowlist", func(e *checkpointEnvelope) { e.Header.Content.MetadataKeys = []string{"secret"} }, true, errCheckpointInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := checkpointTestAlter(t, c, tc.edit, tc.resign)
			if !tc.resign {
				var tampered checkpointEnvelope
				if json.Unmarshal(raw, &tampered) != nil || tampered.Integrity != checkpointTestCandidate(t).envelope.Integrity {
					t.Fatal("header tamper discarded the unchanged valid checksum")
				}
			}
			if _, err := c.decode(bytes.NewReader(raw)); !errors.Is(err, tc.kind) {
				t.Fatalf("expected %v: %v", tc.kind, err)
			}
		})
	}
	raw := checkpointTestCandidate(t).bytes
	for _, bad := range [][]byte{raw[:len(raw)/2], append(append([]byte(nil), raw...), []byte(`{}`)...), bytes.Replace(raw, []byte(`"header":`), []byte(`"unknown":0,"header":`), 1)} {
		if _, err := c.decode(bytes.NewReader(bad)); err == nil {
			t.Fatal("invalid envelope accepted")
		}
	}
	if _, err := c.decode(nil); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
}
func TestCheckpointTypedSchemaCannotBeBypassed(t *testing.T) {
	t.Parallel()
	if _, err := newCheckpointCodec(checkpointPayloadSchema{}, checkpointReadLimits{}); !errors.Is(err, errCheckpointUnsupported) {
		t.Fatal(err)
	}
	c := checkpointTestCodec(t, checkpointReadLimits{})
	identityPrefix := string(checkpointTestBytes())
	identityPrefix = identityPrefix[:strings.Index(identityPrefix, `"origin":`)]
	for _, raw := range []string{
		`{"origin":"origin-1","work":[],"factory":"Run()"}`,
		`{"origin":"origin-1","work":[{"id":"w","epoch":0,"terminalId":""}]}`,
		`{"origin":"origin-1","work":[{"id":"w","epoch":1,"terminalId":"t"},{"id":"v","epoch":1,"terminalId":"t"}]}`,
	} {
		if _, err := c.encode(checkpointTestHeader("checkpoint-1", 1), []byte(identityPrefix+strings.TrimPrefix(raw, "{"))); err == nil {
			t.Fatal("unsupported typed state accepted")
		}
	}
	called := false
	schema := checkpointTestSchema()
	schema.canonicalize = func(json.RawMessage, checkpointReadLimits) (json.RawMessage, uint64, error) {
		called = true
		return nil, 0, nil
	}
	trap, err := newCheckpointCodec(schema, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	bad := checkpointTestAlter(t, c, func(e *checkpointEnvelope) { e.Header.RequiredFeatures = []string{"uninstalled_owner"} }, true)
	if _, err = trap.decode(bytes.NewReader(bad)); !errors.Is(err, errCheckpointUnsupported) || called {
		t.Fatal("unknown required owner reached schema", err)
	}
}
func TestCheckpointReadAndCountBounds(t *testing.T) {
	t.Parallel()
	raw := checkpointTestCandidate(t).bytes
	c := checkpointTestCodec(t, checkpointReadLimits{MaxBytes: 512, MaxStringBytes: 256})
	if _, err := c.decode(bytes.NewReader(raw)); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	for _, l := range []checkpointReadLimits{{MaxBytes: -1}, {MaxDepth: 257}, {MaxStringBytes: 100, MaxBytes: 10}, {MaxFeatures: 1025}, {MaxValues: 1, MaxRecords: 2}} {
		if _, err := l.normalized(); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal(l, err)
		}
	}
	if _, err := checkpointTestCodec(t, checkpointReadLimits{}).decode(checkpointFailReader{}); !errors.Is(err, errCheckpointIO) {
		t.Fatal(err)
	}
}

type checkpointFailReader struct{}

func (checkpointFailReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestCheckpointMandatoryFeaturesAndSafeExtensionErrors(t *testing.T) {
	t.Parallel()
	schema := checkpointTestSchema()
	schema.requiredFeatures = []string{"absent-owner"}
	if _, err := newCheckpointCodec(schema, checkpointReadLimits{}); !errors.Is(err, errCheckpointUnsupported) {
		t.Fatal("schema lacks required owner", err)
	}
	schema = checkpointTestSchema()
	called := false
	schema.canonicalize = func(json.RawMessage, checkpointReadLimits) (json.RawMessage, uint64, error) {
		called = true
		return nil, 0, checkpointHostileError{}
	}
	codec, err := newCheckpointCodec(schema, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	header := checkpointTestHeader("checkpoint-mandatory", 1)
	header.RequiredFeatures = nil
	if _, err = codec.encode(header, checkpointTestBytes()); !errors.Is(err, errCheckpointUnsupported) || called {
		t.Fatal("omitted owner feature reached schema", err)
	}
	header.RequiredFeatures = []string{"fixture_records"}
	if _, err = codec.encode(header, checkpointTestBytes()); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
	if err.Error() == "" {
		t.Fatal("missing safe error")
	}
	header.CheckpointID = strings.Repeat("x", 257)
	called = false
	if _, err = codec.encode(header, checkpointTestBytes()); !errors.Is(err, errCheckpointInvalid) || called {
		t.Fatal("oversized header reached schema", err)
	}
}

func TestCheckpointCanonicalEnvelopeRejectsSemanticAliases(t *testing.T) {
	t.Parallel()
	codec := checkpointTestCodec(t, checkpointReadLimits{})
	candidate := checkpointTestCandidate(t)
	alias := bytes.Replace(candidate.bytes, []byte(`"header":`), []byte(`"Header":`), 1)
	// Same byte length and semantic header integrity: only strict envelope spelling
	// prevents permissive JSON field matching from accepting the alias.
	if _, err := codec.decode(bytes.NewReader(alias)); !errors.Is(err, errCheckpointCorrupt) {
		t.Fatal("case alias accepted", err)
	}
	schema := checkpointTestSchema()
	schema.canonicalize = func(json.RawMessage, checkpointReadLimits) (json.RawMessage, uint64, error) {
		return json.RawMessage(`{ "origin":"origin-1", "work":[] }`), 0, nil
	}
	bad, err := newCheckpointCodec(schema, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bad.encode(checkpointTestHeader("checkpoint-1", 1), checkpointTestBytes()); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal("noncanonical schema output accepted", err)
	}
}

type checkpointHostileError struct{}

func (checkpointHostileError) Error() string { panic("Error inspected") }
func (checkpointHostileError) Is(error) bool { panic("Is inspected") }
func (checkpointHostileError) Unwrap() error { panic("Unwrap inspected") }

func TestCheckpointHeaderBindingReceivesIndependentCopiesAndSafeErrors(t *testing.T) {
	t.Parallel()
	schema := checkpointTestSchema()
	calls := 0
	bind := schema.bind
	schema.bind = func(h checkpointHeader, p json.RawMessage, l checkpointReadLimits) error {
		calls++
		if err := bind(h, p, l); err != nil {
			return err
		}
		h.RequiredFeatures[0] = "changed-header"
		p[0] = '!'
		return nil
	}
	codec, err := newCheckpointCodec(schema, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := codec.encode(checkpointTestHeader("checkpoint-1", 1), checkpointTestBytes())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := codec.decode(bytes.NewReader(candidate.bytes))
	if err != nil || calls != 2 {
		t.Fatal("binder missing on encode/decode", calls, err)
	}
	if candidate.envelope.Header.RequiredFeatures[0] != "fixture_records" || decoded.envelope.Header.RequiredFeatures[0] != "fixture_records" || candidate.envelope.Payload[0] != '{' || decoded.envelope.Payload[0] != '{' {
		t.Fatal("binder mutated retained data")
	}
	schema.bind = func(checkpointHeader, json.RawMessage, checkpointReadLimits) error { return checkpointHostileError{} }
	codec, err = newCheckpointCodec(schema, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = codec.encode(checkpointTestHeader("checkpoint-1", 1), checkpointTestBytes()); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
	if err.Error() == "" {
		t.Fatal("missing safe binding error")
	}
	if _, err = codec.decode(bytes.NewReader(candidate.bytes)); !errors.Is(err, errCheckpointInvalid) {
		t.Fatal(err)
	}
	if err.Error() == "" {
		t.Fatal("missing safe decode binding error")
	}
}
