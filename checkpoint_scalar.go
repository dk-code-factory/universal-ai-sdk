package agents

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// Scalar observations are inert data; these helpers never capture runtime owners.
type checkpointTimestamp struct {
	Present     bool   `json:"present"`
	Seconds     int64  `json:"seconds"`
	Nanoseconds uint32 `json:"nanoseconds"`
}

func checkpointTime(t time.Time) (checkpointTimestamp, error) {
	if t.IsZero() {
		return checkpointTimestamp{}, nil
	}
	out := checkpointTimestamp{true, t.Unix(), uint32(t.Nanosecond())}
	if !out.valid() {
		return checkpointTimestamp{}, checkpointFailure(errCheckpointInvalid, "timestamp", nil)
	}
	return out, nil
}
func (t checkpointTimestamp) valid() bool {
	if !t.Present {
		return t.Seconds == 0 && t.Nanoseconds == 0
	}
	return t.Seconds >= -62135596800 && t.Seconds <= 253402300799 && t.Nanoseconds < 1000000000
}

type checkpointSafeError struct {
	Category       string `json:"category"`
	Cancellation   string `json:"cancellation"`
	Infrastructure string `json:"infrastructure"`
}

func checkpointErrorKind(k ErrorKind) bool {
	switch k {
	case ErrNativeFailure, ErrAuthenticationRequired, ErrUnsupportedFeature, ErrUnavailable, ErrModelUnavailable, ErrProtocolFailure, ErrConversationLost, ErrBackpressure, ErrOwnershipConflict, ErrInterrupted, ErrBudgetExhausted, ErrBudgetUnknownCost:
		return true
	}
	return false
}

// Classify before taking owner locks. No arbitrary error method, joined child,
// native transport frame or diagnostic string is inspected, even content-on.
func checkpointClassifyError(err error) checkpointSafeError {
	if err == nil {
		return checkpointSafeError{Category: "none"}
	}
	if err == context.Canceled {
		return checkpointSafeError{Category: "cancelled", Cancellation: "cancelled"}
	}
	if err == context.DeadlineExceeded {
		return checkpointSafeError{Category: "deadline", Cancellation: "deadline"}
	}
	switch e := err.(type) {
	case checkpointHistoricalError:
		return e.value
	case ErrorKind:
		if checkpointErrorKind(e) {
			return checkpointSafeError{Category: string(e)}
		}
	case *Error:
		if e != nil && checkpointErrorKind(e.Kind) {
			out := checkpointSafeError{Category: string(e.Kind)}
			if e.cause == context.Canceled {
				out.Cancellation = "cancelled"
			}
			if e.cause == context.DeadlineExceeded {
				out.Cancellation = "deadline"
			}
			return out
		}
	case *CollaborationLimitError:
		if e != nil {
			return checkpointSafeError{Category: string(ErrBackpressure), Infrastructure: "collaboration_limit"}
		}
	case *checkpointError:
		if e != nil {
			out := checkpointSafeError{Category: "storage_error", Infrastructure: "storage_io"}
			switch e.kind {
			case errCheckpointLimit:
				out.Infrastructure = "bounds"
			case errCheckpointConflict:
				out.Infrastructure = "conflict"
			case errCheckpointClosed:
				out.Infrastructure = "closed"
			}
			if e.cancellation == context.Canceled {
				out.Cancellation = "cancelled"
			}
			if e.cancellation == context.DeadlineExceeded {
				out.Cancellation = "deadline"
			}
			return out
		}
	}
	return checkpointSafeError{Category: "external_error"}
}
func (e checkpointSafeError) valid() bool {
	if !checkpointOneOf(e.Category, "none", "cancelled", "deadline", "external_error", "storage_error") && !checkpointErrorKind(ErrorKind(e.Category)) {
		return false
	}
	if !checkpointOneOf(e.Cancellation, "", "cancelled", "deadline") || !checkpointOneOf(e.Infrastructure, "", "collaboration_limit", "storage_io", "bounds", "conflict", "closed") {
		return false
	}
	if e.Category == "none" && (e.Cancellation != "" || e.Infrastructure != "") {
		return false
	}
	return true
}

type checkpointContentBounds struct {
	MaxBytes  uint64 `json:"maxBytes"`
	MaxFields uint64 `json:"maxFields"`
	MaxDepth  uint64 `json:"maxDepth"`
}
type checkpointContentConfiguration struct {
	Policy       checkpointContentPolicy `json:"policy"`
	WorkMessages checkpointContentBounds `json:"workMessages"`
	Reports      checkpointContentBounds `json:"reports"`
	Metadata     checkpointContentBounds `json:"metadata"`
	Handoff      checkpointContentBounds `json:"handoff"`
}

func (c checkpointContentConfiguration) normalized() (checkpointContentConfiguration, error) {
	if !checkpointLabels(c.Policy.Categories, 4) || !checkpointLabels(c.Policy.MetadataKeys, 256) {
		return c, checkpointFailure(errCheckpointInvalid, "content_configuration", nil)
	}
	metadata := false
	for _, category := range c.Policy.Categories {
		if !checkpointOneOf(category, "work_messages", "reports", "metadata", "handoff") {
			return c, checkpointFailure(errCheckpointUnsupported, "content_category", nil)
		}
		metadata = metadata || category == "metadata"
	}
	if len(c.Policy.MetadataKeys) > 0 && !metadata {
		return c, checkpointFailure(errCheckpointInvalid, "metadata_allowlist", nil)
	}
	bounds := []*checkpointContentBounds{&c.WorkMessages, &c.Reports, &c.Metadata, &c.Handoff}
	for _, b := range bounds {
		if b.MaxBytes == 0 {
			b.MaxBytes = 64 << 10
		}
		if b.MaxFields == 0 {
			b.MaxFields = 256
		}
		if b.MaxDepth == 0 {
			b.MaxDepth = 16
		}
		if b.MaxBytes > 16<<20 || b.MaxFields > 65536 || b.MaxDepth > 64 {
			return c, checkpointFailure(errCheckpointInvalid, "content_bounds", nil)
		}
	}
	c.Policy = copyCheckpointHeader(checkpointHeader{Content: c.Policy}).Content
	return c, nil
}
func (c checkpointContentConfiguration) category(category string) (checkpointContentBounds, bool) {
	i := sort.SearchStrings(c.Policy.Categories, category)
	enabled := i < len(c.Policy.Categories) && c.Policy.Categories[i] == category
	switch category {
	case "work_messages":
		return c.WorkMessages, enabled
	case "reports":
		return c.Reports, enabled
	case "metadata":
		return c.Metadata, enabled
	case "handoff":
		return c.Handoff, enabled
	}
	return checkpointContentBounds{}, false
}

type checkpointMetadataValue struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}
type checkpointContentValue struct {
	FieldsOmitted bool                      `json:"fieldsOmitted"`
	Category      string                    `json:"category"`
	State         string                    `json:"state"` // absent, omitted, not_approved or included; never a wildcard retry digest
	Text          *string                   `json:"text,omitempty"`
	Structured    json.RawMessage           `json:"structured,omitempty"`
	Metadata      []checkpointMetadataValue `json:"metadata,omitempty"`
}

func checkpointOmission(category string, present, approved, enabled bool) checkpointContentValue {
	state := "absent"
	if present {
		state = "omitted"
		if !approved {
			state = "not_approved"
		} else if enabled {
			state = "included"
		}
	}
	return checkpointContentValue{Category: category, State: state}
}

// ContentOff deliberately does not examine UTF8, JSON, keys, lengths or hashes
// of omitted source content. Callers supply only owner-approved source values.
func checkpointProjectText(c checkpointContentConfiguration, category, text string, structured json.RawMessage, present, approved bool) (checkpointContentValue, error) {
	b, enabled := c.category(category)
	out := checkpointOmission(category, present, approved, enabled)
	if !checkpointOneOf(category, "work_messages", "reports", "handoff") {
		return out, checkpointFailure(errCheckpointUnsupported, "text_category", nil)
	}
	if out.State != "included" {
		return out, nil
	}
	if uint64(len(text)) > b.MaxBytes || uint64(len(structured)) > b.MaxBytes-uint64(len(text)) || !utf8.ValidString(text) {
		return out, checkpointFailure(errCheckpointLimit, "content_bytes", nil)
	}
	copied := strings.Clone(text)
	out.Text = &copied
	if len(structured) > 0 {
		if category != "reports" && category != "handoff" {
			return checkpointContentValue{}, checkpointFailure(errCheckpointInvalid, "structured_category", nil)
		}
		limits := checkpointContentReadLimits(b)
		if err := checkpointScanJSON(structured, limits); err != nil {
			return checkpointContentValue{}, err
		}
		compact, err := json.Marshal(structured)
		if err != nil {
			return checkpointContentValue{}, checkpointFailure(errCheckpointInvalid, "structured_content", nil)
		}
		if uint64(len(compact)) > b.MaxBytes-uint64(len(text)) {
			return checkpointContentValue{}, checkpointFailure(errCheckpointLimit, "content_bytes", nil)
		}
		out.Structured = append(json.RawMessage(nil), compact...)
	}
	return out, nil
}
func checkpointProjectMetadata(c checkpointContentConfiguration, values map[string]string, approved bool) (checkpointContentValue, error) {
	b, enabled := c.category("metadata")
	out := checkpointOmission("metadata", len(values) > 0, approved, enabled)
	if out.State != "included" {
		return out, nil
	}
	var bytesUsed uint64
	for _, key := range c.Policy.MetadataKeys {
		value, present := values[key]
		if !present {
			continue
		}
		n := uint64(len(key)) + uint64(len(value))
		if n > b.MaxBytes-bytesUsed || uint64(len(out.Metadata)) >= b.MaxFields || !utf8.ValidString(value) {
			return checkpointContentValue{}, checkpointFailure(errCheckpointLimit, "metadata_content", nil)
		}
		bytesUsed += n
		out.Metadata = append(out.Metadata, checkpointMetadataValue{strings.Clone(key), strings.Clone(value)})
	}
	out.FieldsOmitted = len(out.Metadata) != len(values)
	return out, nil
}
func checkpointContentReadLimits(b checkpointContentBounds) checkpointReadLimits {
	return checkpointReadLimits{MaxBytes: int64(b.MaxBytes), MaxStringBytes: int(b.MaxBytes), MaxDepth: int(b.MaxDepth), MaxValues: b.MaxFields, MaxRecords: b.MaxFields, MaxFeatures: 64}
}
func checkpointValidateContent(c checkpointContentConfiguration, v checkpointContentValue) error {
	if !checkpointOneOf(v.Category, "work_messages", "reports", "metadata", "handoff") || !checkpointOneOf(v.State, "absent", "omitted", "not_approved", "included") {
		return checkpointFailure(errCheckpointInvalid, "content_marker", nil)
	}
	b, enabled := c.category(v.Category)
	if v.State != "included" {
		if v.FieldsOmitted || v.Text != nil || v.Structured != nil || v.Metadata != nil {
			return checkpointFailure(errCheckpointInvalid, "omitted_content_retained", nil)
		}
		return nil
	}
	if !enabled {
		return checkpointFailure(errCheckpointUnsupported, "content_not_enabled", nil)
	}
	if v.Category == "metadata" {
		if v.Text != nil || v.Structured != nil || uint64(len(v.Metadata)) > b.MaxFields {
			return checkpointFailure(errCheckpointInvalid, "metadata_shape", nil)
		}
		var used uint64
		for i, m := range v.Metadata {
			j := sort.SearchStrings(c.Policy.MetadataKeys, m.Key)
			n := uint64(len(m.Key)) + uint64(len(m.Value))
			if j == len(c.Policy.MetadataKeys) || c.Policy.MetadataKeys[j] != m.Key || i > 0 && v.Metadata[i-1].Key >= m.Key || !utf8.ValidString(m.Value) || n > b.MaxBytes-used {
				return checkpointFailure(errCheckpointInvalid, "metadata_allowlist", nil)
			}
			used += n
		}
		return nil
	}
	if v.FieldsOmitted || v.Text == nil || v.Metadata != nil || !utf8.ValidString(*v.Text) || uint64(len(*v.Text)) > b.MaxBytes || uint64(len(v.Structured)) > b.MaxBytes-uint64(len(*v.Text)) {
		return checkpointFailure(errCheckpointInvalid, "text_content_shape", nil)
	}
	if len(v.Structured) > 0 {
		if v.Category != "reports" && v.Category != "handoff" {
			return checkpointFailure(errCheckpointInvalid, "structured_category", nil)
		}
		if err := checkpointScanJSON(v.Structured, checkpointContentReadLimits(b)); err != nil {
			return err
		}
	}
	return nil
}

func checkpointOneOf(v string, options ...string) bool {
	for _, option := range options {
		if v == option {
			return true
		}
	}
	return false
}
