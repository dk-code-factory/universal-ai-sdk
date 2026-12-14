package agents

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"sort"
	"strings"
	"unicode/utf8"
)

type checkpointPosition struct {
	Revision        uint64 `json:"revision"`
	JournalSequence uint64 `json:"journalSequence"`
	PhysicalVersion uint64 `json:"physicalVersion"`
}

func (p checkpointPosition) precedes(q checkpointPosition) bool {
	return p.Revision <= q.Revision && p.JournalSequence <= q.JournalSequence && p.PhysicalVersion <= q.PhysicalVersion
}

type checkpointContentPolicy struct {
	Categories   []string `json:"categories"`
	MetadataKeys []string `json:"metadataKeys"`
}

type checkpointHeader struct {
	Magic                string                  `json:"magic"`
	Major                uint64                  `json:"major"`
	Minor                uint64                  `json:"minor"`
	MinimumReader        uint64                  `json:"minimumReader"`
	Profile              string                  `json:"profile"`
	RequiredFeatures     []string                `json:"requiredFeatures"`
	CheckpointID         string                  `json:"checkpointId"`
	StoreID              string                  `json:"storeId"`
	CollaborationID      string                  `json:"collaborationId"`
	Position             checkpointPosition      `json:"position"`
	JournalFirst         uint64                  `json:"journalFirst"`
	Generation           uint64                  `json:"generation"`
	ParentGeneration     uint64                  `json:"parentGeneration"`
	ParentPayloadDigest  string                  `json:"parentPayloadDigest"`
	ParentArtifactDigest string                  `json:"parentArtifactDigest"`
	Content              checkpointContentPolicy `json:"content"`
	PayloadBytes         uint64                  `json:"payloadBytes"`
	Records              uint64                  `json:"records"`
	ArtifactBytes        uint64                  `json:"artifactBytes"`
	PayloadDigest        string                  `json:"payloadDigest"`
}

type checkpointEnvelope struct {
	Header    checkpointHeader `json:"header"`
	Payload   json.RawMessage  `json:"payload"`
	Integrity string           `json:"integrity"`
}

// canonicalize must decode a concrete typed DTO, reject unknown fields and all
// unsupported required owner records/features, validate its causal invariants,
// and return deterministic JSON plus its exact record count. It must never
// execute stored content. There is no default production owner schema here.
// The schema is installed in code, never loaded from checkpoint bytes. Its
// mandatory binder must compare payload-derived identity and revision to header.
type checkpointPayloadSchema struct {
	profile          string
	features         []string
	requiredFeatures []string
	canonicalize     func(json.RawMessage, checkpointReadLimits) (json.RawMessage, uint64, error)
	bind             func(checkpointHeader, json.RawMessage, checkpointReadLimits) error
}
type checkpointCodec struct {
	schema checkpointPayloadSchema
	limits checkpointReadLimits
}

func newCheckpointCodec(schema checkpointPayloadSchema, limits checkpointReadLimits) (*checkpointCodec, error) {
	l, err := limits.normalized()
	if err != nil {
		return nil, err
	}
	if !checkpointLabel(schema.profile) || schema.canonicalize == nil || schema.bind == nil || len(schema.features) > l.MaxFeatures || len(schema.requiredFeatures) > l.MaxFeatures {
		return nil, checkpointFailure(errCheckpointUnsupported, "payload_schema", nil)
	}
	features := append([]string(nil), schema.features...)
	sort.Strings(features)
	if !checkpointLabels(features, l.MaxFeatures) {
		return nil, checkpointFailure(errCheckpointInvalid, "schema_features", nil)
	}
	required := append([]string(nil), schema.requiredFeatures...)
	sort.Strings(required)
	if !checkpointLabels(required, l.MaxFeatures) {
		return nil, checkpointFailure(errCheckpointInvalid, "schema_required_features", nil)
	}
	for _, feature := range required {
		i := sort.SearchStrings(features, feature)
		if i == len(features) || features[i] != feature {
			return nil, checkpointFailure(errCheckpointUnsupported, "schema_required_feature", nil)
		}
	}
	schema.features = features
	schema.requiredFeatures = required
	return &checkpointCodec{schema: schema, limits: l}, nil
}

type checkpointCandidate struct {
	envelope       checkpointEnvelope
	bytes          []byte
	artifactDigest string
}

func checkpointDigest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func checkpointDigestValid(s string) bool {
	if len(s) != 64 {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(b) == s
}
func checkpointLabel(s string) bool {
	return len(s) > 0 && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) != ""
}
func checkpointLabels(ss []string, max int) bool {
	if len(ss) > max {
		return false
	}
	for i, s := range ss {
		if !checkpointLabel(s) || i > 0 && ss[i-1] >= s {
			return false
		}
	}
	return true
}
func copyCheckpointHeader(h checkpointHeader) checkpointHeader {
	h.RequiredFeatures = append([]string(nil), h.RequiredFeatures...)
	h.Content.Categories = append([]string(nil), h.Content.Categories...)
	h.Content.MetadataKeys = append([]string(nil), h.Content.MetadataKeys...)
	return h
}
func (c *checkpointCodec) validateHeader(h checkpointHeader) error {
	if h.Magic != "universal-ai-sdk/checkpoint" || h.Major != 1 || h.Minor != 0 || h.MinimumReader != 1 || h.Profile != c.schema.profile {
		return checkpointFailure(errCheckpointUnsupported, "format_version_or_profile", nil)
	}
	if !checkpointLabel(h.CheckpointID) || !checkpointLabel(h.StoreID) || !checkpointLabel(h.CollaborationID) || h.Generation == 0 || h.ParentGeneration == math.MaxUint64 || h.Generation != h.ParentGeneration+1 {
		return checkpointFailure(errCheckpointInvalid, "identity_or_generation", nil)
	}
	if h.ParentGeneration == 0 {
		if h.ParentPayloadDigest != "" || h.ParentArtifactDigest != "" {
			return checkpointFailure(errCheckpointInvalid, "genesis_parent", nil)
		}
	} else if !checkpointDigestValid(h.ParentPayloadDigest) || !checkpointDigestValid(h.ParentArtifactDigest) {
		return checkpointFailure(errCheckpointInvalid, "parent_digest", nil)
	}
	if !checkpointLabels(h.RequiredFeatures, c.limits.MaxFeatures) {
		return checkpointFailure(errCheckpointInvalid, "required_features", nil)
	}
	for _, feature := range h.RequiredFeatures {
		i := sort.SearchStrings(c.schema.features, feature)
		if i == len(c.schema.features) || c.schema.features[i] != feature {
			return checkpointFailure(errCheckpointUnsupported, "required_feature", nil)
		}
	}
	for _, feature := range c.schema.requiredFeatures {
		i := sort.SearchStrings(h.RequiredFeatures, feature)
		if i == len(h.RequiredFeatures) || h.RequiredFeatures[i] != feature {
			return checkpointFailure(errCheckpointUnsupported, "missing_required_feature", nil)
		}
	}
	if h.JournalFirst > h.Position.JournalSequence || h.Position.JournalSequence != 0 && h.JournalFirst == 0 || h.Position.JournalSequence == 0 && h.JournalFirst != 0 {
		return checkpointFailure(errCheckpointInvalid, "journal_range", nil)
	}
	if !checkpointLabels(h.Content.Categories, 4) || !checkpointLabels(h.Content.MetadataKeys, 256) {
		return checkpointFailure(errCheckpointInvalid, "content_policy", nil)
	}
	metadata := false
	for _, cat := range h.Content.Categories {
		switch cat {
		case "work_messages", "reports", "handoff":
		case "metadata":
			metadata = true
		default:
			return checkpointFailure(errCheckpointUnsupported, "content_category", nil)
		}
	}
	if len(h.Content.MetadataKeys) > 0 && !metadata {
		return checkpointFailure(errCheckpointInvalid, "metadata_content_policy", nil)
	}
	if h.PayloadBytes > uint64(c.limits.MaxBytes) || h.ArtifactBytes > uint64(c.limits.MaxBytes) || h.Records > c.limits.MaxRecords || !checkpointDigestValid(h.PayloadDigest) {
		return checkpointFailure(errCheckpointInvalid, "payload_bounds", nil)
	}
	return nil
}
func checkpointInner(e checkpointEnvelope) []byte {
	b, _ := json.Marshal(struct {
		Header  checkpointHeader `json:"header"`
		Payload json.RawMessage  `json:"payload"`
	}{e.Header, e.Payload})
	return b
}
func (c *checkpointCodec) payload(raw json.RawMessage) (json.RawMessage, uint64, error) {
	if err := checkpointScanJSON(raw, c.limits); err != nil {
		return nil, 0, err
	}
	canonical, records, err := c.schema.canonicalize(append(json.RawMessage(nil), raw...), c.limits)
	if err != nil {
		return nil, 0, checkpointBoundaryFailure(err, errCheckpointInvalid, "payload_schema")
	}
	if records > c.limits.MaxRecords {
		return nil, 0, checkpointFailure(errCheckpointLimit, "payload_records", nil)
	}
	if err := checkpointScanJSON(canonical, c.limits); err != nil {
		return nil, 0, err
	}
	// RawMessage's envelope encoding must preserve these exact canonical bytes.
	encoded, err := json.Marshal(canonical)
	if err != nil || !bytes.Equal(encoded, canonical) {
		return nil, 0, checkpointFailure(errCheckpointInvalid, "schema_noncanonical_json", nil)
	}
	return append(json.RawMessage(nil), canonical...), records, nil
}
func (c *checkpointCodec) encode(h checkpointHeader, raw json.RawMessage) (*checkpointCandidate, error) {
	// Precheck header counts, fixed label limits, and supported features before
	// copying or invoking the schema. Configured lexical limits also apply to
	// the final encoded envelope below.
	h.Magic = "universal-ai-sdk/checkpoint"
	h.Major = 1
	h.Minor = 0
	h.MinimumReader = 1
	h.Profile = c.schema.profile
	h.PayloadBytes, h.Records, h.ArtifactBytes = 0, 0, 0
	h.PayloadDigest = strings.Repeat("0", 64)
	if err := c.validateHeader(h); err != nil {
		return nil, err
	}
	h = copyCheckpointHeader(h)
	payload, records, err := c.payload(raw)
	if err != nil {
		return nil, err
	}
	h.PayloadBytes = uint64(len(payload))
	h.Records = records
	h.PayloadDigest = checkpointDigest(payload)
	e := checkpointEnvelope{Header: h, Payload: payload, Integrity: strings.Repeat("0", 64)}
	// ArtifactBytes contains its own decimal width. This monotone fixed point
	// stabilizes in at most a few digits, without a self-referential digest.
	for i := 0; i < 20; i++ {
		b, _ := json.Marshal(e)
		n := uint64(len(b) + 1)
		if e.Header.ArtifactBytes == n {
			break
		}
		e.Header.ArtifactBytes = n
	}
	if err = c.validateHeader(e.Header); err != nil {
		return nil, err
	}
	e.Integrity = checkpointDigest(checkpointInner(e))
	b, _ := json.Marshal(e)
	b = append(b, '\n')
	if uint64(len(b)) != e.Header.ArtifactBytes || int64(len(b)) > c.limits.MaxBytes {
		return nil, checkpointFailure(errCheckpointLimit, "artifact_bytes", nil)
	}
	if err = checkpointScanJSON(b, c.limits); err != nil {
		return nil, err
	}
	if err := c.bindHeader(e.Header, e.Payload); err != nil {
		return nil, err
	}
	return &checkpointCandidate{envelope: e, bytes: b, artifactDigest: checkpointDigest(b)}, nil
}

// Binding is code-owned, never supplied by an artifact. Copies prevent a
// validator from mutating the retained header/payload or committed bytes.
func (c *checkpointCodec) bindHeader(h checkpointHeader, payload json.RawMessage) error {
	if c.schema.bind == nil {
		return checkpointFailure(errCheckpointUnsupported, "header_binding", nil)
	}
	if err := c.schema.bind(copyCheckpointHeader(h), append(json.RawMessage(nil), payload...), c.limits); err != nil {
		return checkpointBoundaryFailure(err, errCheckpointInvalid, "header_binding")
	}
	return nil
}

func (c *checkpointCodec) decode(r io.Reader) (*checkpointCandidate, error) {
	if r == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "reader", nil)
	}
	b, err := io.ReadAll(io.LimitReader(r, c.limits.MaxBytes+1))
	if err != nil {
		return nil, checkpointFailure(errCheckpointIO, "read", err)
	}
	if int64(len(b)) > c.limits.MaxBytes {
		return nil, checkpointFailure(errCheckpointLimit, "artifact_bytes", nil)
	}
	if err = checkpointScanEnvelopeJSON(b, c.limits); err != nil {
		return nil, err
	}
	var e checkpointEnvelope
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&e) != nil {
		return nil, checkpointFailure(errCheckpointCorrupt, "envelope", nil)
	}
	if err = c.validateHeader(e.Header); err != nil {
		return nil, err
	}
	if e.Header.ArtifactBytes != uint64(len(b)) || e.Header.PayloadBytes != uint64(len(e.Payload)) || !checkpointDigestValid(e.Integrity) || checkpointDigest(e.Payload) != e.Header.PayloadDigest || checkpointDigest(checkpointInner(e)) != e.Integrity {
		return nil, checkpointFailure(errCheckpointCorrupt, "integrity", nil)
	}
	// Exact canonical envelope spelling also rejects encoding/json's permissive
	// case-insensitive aliases (e.g. both "header" and "Header") and hidden data
	// in an otherwise ignored duplicate semantic field.
	canonicalEnvelope, marshalErr := json.Marshal(e)
	canonicalEnvelope = append(canonicalEnvelope, '\n')
	if marshalErr != nil || !bytes.Equal(canonicalEnvelope, b) {
		return nil, checkpointFailure(errCheckpointCorrupt, "noncanonical_envelope", nil)
	}
	payload, records, err := c.payload(e.Payload)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(payload, e.Payload) || records != e.Header.Records {
		return nil, checkpointFailure(errCheckpointCorrupt, "noncanonical_payload_or_count", nil)
	}
	if err := c.bindHeader(e.Header, e.Payload); err != nil {
		return nil, err
	}
	return &checkpointCandidate{envelope: e, bytes: append([]byte(nil), b...), artifactDigest: checkpointDigest(b)}, nil
}
