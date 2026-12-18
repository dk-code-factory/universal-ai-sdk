package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Transport is validated by a mandatory code-owned schema. Public APIs never
// substitute an arbitrary map or omit required owner features to accept a cut.
// Runtime capture must also establish complete source-owner coverage.
var (
	errCheckpointInvalid     = errors.New("invalid checkpoint")
	errCheckpointCorrupt     = errors.New("corrupt checkpoint")
	errCheckpointUnsupported = errors.New("unsupported checkpoint")
	errCheckpointConflict    = errors.New("checkpoint conflict")
	errCheckpointBusy        = errors.New("checkpoint writer busy")
	errCheckpointUnconfirmed = errors.New("checkpoint durability unconfirmed")
	errCheckpointClosed      = errors.New("checkpoint store closed")
	errCheckpointIO          = errors.New("checkpoint storage failure")
	errCheckpointLimit       = errors.New("checkpoint bound exhausted")
)

type checkpointError struct {
	kind         error
	operation    string
	cancellation error
}

func (e *checkpointError) Kind() error {
	if e == nil {
		return nil
	}
	return e.kind
}
func (e *checkpointError) Operation() string {
	if e == nil {
		return ""
	}
	return e.operation
}
func (e *checkpointError) Error() string { return e.kind.Error() + ": " + e.operation }
func (e *checkpointError) Is(target error) bool {
	return target == e.kind || e.cancellation != nil && target == e.cancellation
}
func (e *checkpointError) Unwrap() error { return e.cancellation }
func checkpointFailure(kind error, operation string, cause error) error {
	// Neither paths nor arbitrary Error/Is/Unwrap/JSON callbacks are retained.
	var cancellation error
	if cause == context.Canceled || cause == context.DeadlineExceeded {
		cancellation = cause
	}
	return &checkpointError{kind: kind, operation: operation, cancellation: cancellation}
}

// Only SDK-owned errors may cross an internal extension boundary unchanged.
// In particular, inspecting arbitrary Is/Unwrap/Error methods is forbidden.
func checkpointBoundaryFailure(err error, fallback error, operation string) error {
	if owned, ok := err.(*checkpointError); ok {
		return owned
	}
	return checkpointFailure(fallback, operation, err)
}

type checkpointReadLimits struct {
	MaxBytes       int64
	MaxStringBytes int
	MaxDepth       int
	MaxValues      uint64
	MaxRecords     uint64
	MaxFeatures    int
	// MaxValidationBytes bounds cumulative encoded typed-row bytes traversed by
	// causal historical FK validation, independently of artifact/row counts. It
	// defaults to 64 GiB and can be raised to 1 TiB. Journal integration must reserve
	// sufficient validation capacity before accepting irreversible owner work.
	MaxValidationBytes uint64
}

func (l checkpointReadLimits) normalized() (checkpointReadLimits, error) {
	if l.MaxBytes < 0 || l.MaxStringBytes < 0 || l.MaxDepth < 0 || l.MaxFeatures < 0 {
		return l, checkpointFailure(errCheckpointInvalid, "read_limits", nil)
	}
	if l.MaxBytes == 0 {
		l.MaxBytes = 64 << 20
	}
	if l.MaxStringBytes == 0 {
		l.MaxStringBytes = 64 << 10
	}
	if l.MaxDepth == 0 {
		l.MaxDepth = 32
	}
	if l.MaxValues == 0 {
		l.MaxValues = 4 << 20
	}
	if l.MaxRecords == 0 {
		l.MaxRecords = 65536
	}
	if l.MaxFeatures == 0 {
		l.MaxFeatures = 64
	}
	if l.MaxValidationBytes == 0 {
		l.MaxValidationBytes = 64 << 30
	}
	// Limits must themselves be representable by the bounded reader and scanner.
	if l.MaxBytes > 1<<30 || int64(l.MaxStringBytes) > l.MaxBytes || l.MaxDepth > 256 || l.MaxFeatures > 1024 || l.MaxValues > 1<<30 || l.MaxRecords > l.MaxValues || l.MaxValidationBytes > 1<<40 {
		return l, checkpointFailure(errCheckpointInvalid, "read_limits", nil)
	}
	return l, nil
}

// The lexical pass bounds strings, nesting, containers and values before typed
// decoding allocates them. It rejects duplicate decoded keys (including escaped
// aliases), malformed Unicode, nonfinite numeric overflow and trailing values.
// Its maps are transient object-key sets, never stored owner state.
type checkpointJSONScanner struct {
	b          []byte
	at         int
	limits     checkpointReadLimits
	values     uint64
	shapeBytes uint64
}

func checkpointScanJSON(b []byte, l checkpointReadLimits) error {
	return checkpointScanJSONShape(b, l, nil)
}

// Shapes are code-owned preallocation bounds. Artifact data cannot select them.
type checkpointJSONShape struct {
	maxItems  int
	fields    map[string]*checkpointJSONShape
	element   *checkpointJSONShape
	itemBytes uint64
}

func checkpointScanEnvelopeJSON(b []byte, l checkpointReadLimits) error {
	return checkpointScanJSONShape(b, l, &checkpointJSONShape{fields: map[string]*checkpointJSONShape{
		"header": {fields: map[string]*checkpointJSONShape{
			"requiredFeatures": {maxItems: l.MaxFeatures},
			"content": {fields: map[string]*checkpointJSONShape{
				"categories":   {maxItems: 4},
				"metadataKeys": {maxItems: 256},
			}},
		}},
	}})
}

func checkpointScanJSONShape(b []byte, l checkpointReadLimits, shape *checkpointJSONShape) error {
	if int64(len(b)) > l.MaxBytes {
		return checkpointFailure(errCheckpointLimit, "json_bytes", nil)
	}
	if !utf8.Valid(b) {
		return checkpointFailure(errCheckpointCorrupt, "utf8", nil)
	}
	s := checkpointJSONScanner{b: b, limits: l}
	if err := s.value(0, shape); err != nil {
		return err
	}
	s.space()
	if s.at != len(b) {
		return checkpointFailure(errCheckpointCorrupt, "trailing_json", nil)
	}
	return nil
}
func (s *checkpointJSONScanner) space() {
	for s.at < len(s.b) {
		switch s.b[s.at] {
		case ' ', '\n', '\r', '\t':
			s.at++
		default:
			return
		}
	}
}
func (s *checkpointJSONScanner) value(depth int, shape *checkpointJSONShape) error {
	s.space()
	if depth > s.limits.MaxDepth || s.values >= s.limits.MaxValues {
		return checkpointFailure(errCheckpointLimit, "json_depth_or_values", nil)
	}
	s.values++
	if s.at >= len(s.b) {
		return checkpointFailure(errCheckpointCorrupt, "json_value", nil)
	}
	switch s.b[s.at] {
	case '{', '[':
		object := s.b[s.at] == '{'
		s.at++
		s.space()
		end := byte(']')
		if object {
			end = '}'
		}
		if s.at < len(s.b) && s.b[s.at] == end {
			s.at++
			return nil
		}
		seen := make(map[string]struct{})
		items := 0
		for {
			var child *checkpointJSONShape
			if object {
				s.space()
				key, err := s.stringValue()
				if err != nil {
					return err
				}
				if _, ok := seen[key]; ok {
					return checkpointFailure(errCheckpointCorrupt, "duplicate_key", nil)
				}
				seen[key] = struct{}{}
				if shape != nil {
					var known bool
					child, known = shape.fields[key]
					if !known {
						for name := range shape.fields {
							if strings.EqualFold(name, key) {
								return checkpointFailure(errCheckpointCorrupt, "json_field_alias", nil)
							}
						}
					}
				}
				if uint64(len(seen)) > s.limits.MaxValues {
					return checkpointFailure(errCheckpointLimit, "json_keys", nil)
				}
				s.space()
				if s.at >= len(s.b) || s.b[s.at] != ':' {
					return checkpointFailure(errCheckpointCorrupt, "json_colon", nil)
				}
				s.at++
			} else {
				items++
				if shape != nil && shape.maxItems > 0 && items > shape.maxItems {
					return checkpointFailure(errCheckpointLimit, "json_array_items", nil)
				}
				if shape != nil {
					if shape.itemBytes > uint64(s.limits.MaxBytes)-s.shapeBytes {
						return checkpointFailure(errCheckpointLimit, "json_shape_allocation", nil)
					}
					s.shapeBytes += shape.itemBytes
					child = shape.element
				}
			}
			if err := s.value(depth+1, child); err != nil {
				return err
			}
			s.space()
			if s.at >= len(s.b) {
				return checkpointFailure(errCheckpointCorrupt, "json_container", nil)
			}
			if s.b[s.at] == end {
				s.at++
				return nil
			}
			if s.b[s.at] != ',' {
				return checkpointFailure(errCheckpointCorrupt, "json_comma", nil)
			}
			s.at++
		}
	case '"':
		_, err := s.stringValue()
		return err
	case 't':
		return s.literal("true")
	case 'f':
		return s.literal("false")
	case 'n':
		return s.literal("null")
	default:
		start := s.at
		for s.at < len(s.b) && strings.ContainsRune("-+0123456789.eE", rune(s.b[s.at])) {
			s.at++
			if s.at-start > s.limits.MaxStringBytes {
				return checkpointFailure(errCheckpointLimit, "json_number", nil)
			}
		}
		if start == s.at {
			return checkpointFailure(errCheckpointCorrupt, "json_number", nil)
		}
		raw := s.b[start:s.at]
		if !json.Valid(raw) {
			return checkpointFailure(errCheckpointCorrupt, "json_number", nil)
		}
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
			return checkpointFailure(errCheckpointCorrupt, "number_overflow", nil)
		}
		return nil
	}
}
func (s *checkpointJSONScanner) literal(v string) error {
	if !bytes.HasPrefix(s.b[s.at:], []byte(v)) {
		return checkpointFailure(errCheckpointCorrupt, "json_literal", nil)
	}
	s.at += len(v)
	return nil
}
func (s *checkpointJSONScanner) stringValue() (string, error) {
	if s.at >= len(s.b) || s.b[s.at] != '"' {
		return "", checkpointFailure(errCheckpointCorrupt, "json_string", nil)
	}
	start := s.at
	s.at++
	escaped := false
	for s.at < len(s.b) {
		if s.at-start-1 > s.limits.MaxStringBytes {
			return "", checkpointFailure(errCheckpointLimit, "json_string", nil)
		}
		b := s.b[s.at]
		s.at++
		if b == '"' {
			// The whole input passed UTF-8 validation, and this loop checked
			// controls and the byte limit. Plain strings need no JSON decoding.
			if !escaped {
				return string(s.b[start+1 : s.at-1]), nil
			}
			var v string
			if json.Unmarshal(s.b[start:s.at], &v) != nil || len(v) > s.limits.MaxStringBytes {
				return "", checkpointFailure(errCheckpointCorrupt, "json_string", nil)
			}
			return v, nil
		}
		if b < 0x20 {
			return "", checkpointFailure(errCheckpointCorrupt, "json_control", nil)
		}
		if b == '\\' {
			escaped = true
			if s.at >= len(s.b) {
				break
			}
			e := s.b[s.at]
			s.at++
			if e == 'u' {
				code, ok := s.unicodeEscape()
				if !ok {
					return "", checkpointFailure(errCheckpointCorrupt, "unicode_escape", nil)
				}
				if code >= 0xd800 && code <= 0xdbff {
					if s.at+2 > len(s.b) || s.b[s.at] != '\\' || s.b[s.at+1] != 'u' {
						return "", checkpointFailure(errCheckpointCorrupt, "unicode_surrogate", nil)
					}
					s.at += 2
					low, ok := s.unicodeEscape()
					if !ok || low < 0xdc00 || low > 0xdfff {
						return "", checkpointFailure(errCheckpointCorrupt, "unicode_surrogate", nil)
					}
				} else if code >= 0xdc00 && code <= 0xdfff {
					return "", checkpointFailure(errCheckpointCorrupt, "unicode_surrogate", nil)
				}
			} else if !strings.ContainsRune("\"\\/bfnrt", rune(e)) {
				return "", checkpointFailure(errCheckpointCorrupt, "json_escape", nil)
			}
		}
	}
	return "", checkpointFailure(errCheckpointCorrupt, "unterminated_string", nil)
}
func (s *checkpointJSONScanner) unicodeEscape() (uint64, bool) {
	if s.at+4 > len(s.b) {
		return 0, false
	}
	v, err := strconv.ParseUint(string(s.b[s.at:s.at+4]), 16, 16)
	s.at += 4
	return v, err == nil
}
