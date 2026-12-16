package data

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"path"
	"sort"
	"strings"
	"unicode/utf8"
)

type KeyCodec[K any] interface {
	ID() string
	Encode(K) (string, error)
	Decode(string) (K, error)
}
type Contract[T any] interface {
	ID() string
	Schema() map[string]any
	Encode(T) (json.RawMessage, error)
	Decode(json.RawMessage) (T, error)
}
type jsonKey[K any] struct {
	id       string
	validate func(K) error
}

func StringKey() KeyCodec[string] { return stringKey{} }

type stringKey struct{}

func (stringKey) ID() string { return "string/v1" }
func (stringKey) Encode(v string) (string, error) {
	if !validText(v) {
		return "", ErrInvalidKey
	}
	return v, nil
}
func (s stringKey) Decode(v string) (string, error)                { return s.Encode(v) }
func JSONKey[K any](id string, validate func(K) error) KeyCodec[K] { return jsonKey[K]{id, validate} }
func (k jsonKey[K]) ID() string                                    { return k.id }
func (k jsonKey[K]) Encode(v K) (string, error) {
	if !versionID(k.id) {
		return "", ErrInvalidKey
	}
	if k.validate != nil {
		if err := k.validate(v); err != nil {
			return "", fmt.Errorf("%w: typed validation", ErrInvalidKey)
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", ErrInvalidKey
	}
	var value any
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if d.Decode(&value) != nil {
		return "", ErrInvalidKey
	}
	b, err = json.Marshal(value)
	if err != nil {
		return "", ErrInvalidKey
	}
	return string(b), nil
}
func (k jsonKey[K]) Decode(s string) (K, error) {
	var v K
	if json.Unmarshal([]byte(s), &v) != nil {
		return v, ErrInvalidKey
	}
	_, err := k.Encode(v)
	return v, err
}

type jsonContract[T any] struct {
	id       string
	document map[string]any
	schema   *jsonschema.Schema
	validate func(T) error
}
type noNetwork struct{}

func (noNetwork) Load(string) (any, error) { return nil, ErrInvalidConfig }
func compileSchema(document map[string]any) (compiled *jsonschema.Schema, err error) {
	defer func() {
		if recover() != nil {
			compiled = nil
			err = ErrInvalidConfig
		}
	}()
	b, e := json.Marshal(document)
	if e != nil || document == nil {
		return nil, ErrInvalidConfig
	}
	v, e := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if e != nil {
		return nil, ErrInvalidConfig
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(noNetwork{})
	if c.AddResource("urn:data", v) != nil {
		return nil, ErrInvalidConfig
	}
	compiled, e = c.Compile("urn:data")
	if e != nil {
		return nil, ErrInvalidConfig
	}
	return compiled, nil
}
func JSONContract[T any](id string, schema map[string]any, validate func(T) error) (Contract[T], error) {
	if !versionID(id) {
		return nil, ErrInvalidConfig
	}
	c, e := compileSchema(schema)
	if e != nil {
		return nil, e
	}
	return &jsonContract[T]{id, copyJSON(schema), c, validate}, nil
}
func (c *jsonContract[T]) ID() string             { return c.id }
func (c *jsonContract[T]) Schema() map[string]any { return copyJSON(c.document) }
func (c *jsonContract[T]) check(b []byte) error {
	v, e := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if e != nil || c.schema.Validate(v) != nil {
		return ErrInvalidRecord
	}
	return nil
}
func (c *jsonContract[T]) Encode(v T) (json.RawMessage, error) {
	b, e := json.Marshal(v)
	if e != nil || c.check(b) != nil {
		return nil, ErrInvalidRecord
	}
	if c.validate != nil && c.validate(v) != nil {
		return nil, ErrInvalidRecord
	}
	return b, nil
}
func (c *jsonContract[T]) Decode(b json.RawMessage) (T, error) {
	var v T
	if c.check(b) != nil || json.Unmarshal(b, &v) != nil {
		return v, ErrInvalidRecord
	}
	if c.validate != nil && c.validate(v) != nil {
		return v, ErrInvalidRecord
	}
	return v, nil
}
func copyJSON[T any](v T) T {
	b, e := json.Marshal(v)
	if e != nil {
		panic("data: invalid internal JSON")
	}
	var out T
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if d.Decode(&out) != nil {
		panic("data: invalid internal JSON")
	}
	return out
}
func digest(v any) string {
	b, _ := json.Marshal(v)
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}
func newID() string {
	var b [16]byte
	if _, e := rand.Read(b[:]); e != nil {
		panic(e)
	}
	return hex.EncodeToString(b[:])
}
func validText(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func versionID(s string) bool {
	name, version, ok := strings.Cut(s, "/")
	return ok && validText(name) && validText(version)
}
func normalizeScope(s Scope) (Scope, error) {
	out := Scope{Labels: map[string]string{}}
	for k, v := range s.Labels {
		if !validText(k) || !validText(v) {
			return Scope{}, ErrInvalidConfig
		}
		out.Labels[k] = v
	}
	for _, p := range s.Paths {
		if p == "" || strings.Contains(p, "\\") || strings.HasPrefix(p, "/") || strings.ContainsRune(p, 0) {
			return Scope{}, ErrInvalidConfig
		}
		p = path.Clean(p)
		if p == ".." || strings.HasPrefix(p, "../") {
			return Scope{}, ErrInvalidConfig
		}
		out.Paths = append(out.Paths, p)
	}
	sort.Strings(out.Paths)
	return out, nil
}
func withinPath(child, parent string) bool {
	return parent == "." || child == parent || strings.HasPrefix(child, parent+"/")
}

// narrowScope intersects restrictions. Empty fields mean unrestricted.
func narrowScope(a, b Scope) (Scope, error) {
	a, e := normalizeScope(a)
	if e != nil {
		return Scope{}, e
	}
	b, e = normalizeScope(b)
	if e != nil {
		return Scope{}, e
	}
	for k, v := range b.Labels {
		if x, ok := a.Labels[k]; ok && x != v {
			return Scope{}, ErrForbidden
		}
		a.Labels[k] = v
	}
	if len(a.Paths) == 0 {
		a.Paths = b.Paths
		return a, nil
	}
	if len(b.Paths) == 0 {
		return a, nil
	}
	paths := []string{}
	for _, x := range a.Paths {
		for _, y := range b.Paths {
			if withinPath(x, y) {
				paths = append(paths, x)
			} else if withinPath(y, x) {
				paths = append(paths, y)
			}
		}
	}
	if len(paths) == 0 {
		return Scope{}, ErrForbidden
	}
	a.Paths = paths
	return a, nil
}
func scopeAllows(restriction, record Scope) bool {
	for k, v := range restriction.Labels {
		if record.Labels[k] != v {
			return false
		}
	}
	if len(restriction.Paths) == 0 {
		return true
	}
	if len(record.Paths) == 0 {
		return false
	}
	for _, p := range record.Paths {
		ok := false
		for _, r := range restriction.Paths {
			if withinPath(p, r) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}
func defaultLimits() Limits {
	return Limits{
		MaxPendingRuns:      128,
		MaxPendingProposals: 1024,
		MaxRecordBytes:      256 << 10,
		MaxProposalBytes:    4 << 20,
		MaxSourceBytes:      16 << 20,
		MaxExportBytes:      4 << 20,
		MaxPageSize:         100,
		MaxCursorPins:       16,
		MaxRepairs:          3,
		MaxRevalidations:    3,
		MaxRunDuration:      10 * 60 * 1e9,
	}
}
func mergeLimits(base, override Limits) (Limits, error) {
	values := []*int{&base.MaxPendingRuns, &base.MaxPendingProposals, &base.MaxRecordBytes, &base.MaxProposalBytes, &base.MaxSourceBytes, &base.MaxExportBytes, &base.MaxPageSize, &base.MaxCursorPins, &base.MaxRepairs, &base.MaxRevalidations}
	other := []int{override.MaxPendingRuns, override.MaxPendingProposals, override.MaxRecordBytes, override.MaxProposalBytes, override.MaxSourceBytes, override.MaxExportBytes, override.MaxPageSize, override.MaxCursorPins, override.MaxRepairs, override.MaxRevalidations}
	for j, v := range other {
		if v < 0 {
			return Limits{}, ErrInvalidConfig
		}
		if v > 0 {
			*values[j] = v
		}
	}
	if override.MaxRunDuration < 0 {
		return Limits{}, ErrInvalidConfig
	}
	if override.MaxRunDuration > 0 {
		base.MaxRunDuration = override.MaxRunDuration
	}
	return base, nil
}

// registeredContract freezes the wire contract at registration and checks custom
// codecs too. Caller implementations cannot change a running tool's schema.
type registeredContract[T any] struct {
	original Contract[T]
	id       string
	document map[string]any
	schema   *jsonschema.Schema
}

func (c *registeredContract[T]) ID() string             { return c.id }
func (c *registeredContract[T]) Schema() map[string]any { return copyJSON(c.document) }
func (c *registeredContract[T]) validate(b json.RawMessage) error {
	v, e := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if e != nil || c.schema.Validate(v) != nil {
		return ErrInvalidRecord
	}
	return nil
}
func (c *registeredContract[T]) Encode(v T) (json.RawMessage, error) {
	b, e := c.original.Encode(v)
	if e != nil {
		return nil, e
	}
	if e = c.validate(b); e != nil {
		return nil, e
	}
	return append(json.RawMessage(nil), b...), nil
}
func (c *registeredContract[T]) Decode(b json.RawMessage) (T, error) {
	var empty T
	if e := c.validate(b); e != nil {
		return empty, e
	}
	return c.original.Decode(append(json.RawMessage(nil), b...))
}

func encodeRecord[T any](contract Contract[T], record Record[T]) (Record[json.RawMessage], error) {
	value, e := contract.Encode(record.Value)
	if e != nil {
		return Record[json.RawMessage]{}, e
	}
	return Record[json.RawMessage]{record.ID, record.Revision, record.Key, record.Title, record.Context, value, copyJSON(record.Scope), copyJSON(record.Sources)}, nil
}
func encodeProposal[T any](contract Contract[T], proposal Proposal[T]) (Proposal[json.RawMessage], error) {
	out := Proposal[json.RawMessage]{RequestKey: proposal.RequestKey, Base: proposal.Base, Changes: []Change[json.RawMessage]{}}
	for _, change := range proposal.Changes {
		ch := Change[json.RawMessage]{Kind: change.Kind, Key: change.Key, ExpectedRevision: change.ExpectedRevision, SourceRevision: change.SourceRevision}
		if change.Record != nil {
			record, e := encodeRecord(contract, *change.Record)
			if e != nil {
				return out, e
			}
			ch.Record = &record
		}
		out.Changes = append(out.Changes, ch)
	}
	return out, nil
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
