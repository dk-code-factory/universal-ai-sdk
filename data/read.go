package data

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

type pageCursor struct {
	Query   string
	Offset  int
	Expires time.Time
}
type ReadView[T any] struct {
	mu           sync.Mutex
	catalog      *Catalog
	info         SnapshotInfo
	records      map[string]Record[json.RawMessage]
	contract     Contract[T]
	limits       Limits
	scope        Scope
	pin          string
	closed       bool
	cursorKey    string
	cursorExpiry time.Time
	lease        time.Duration
}

func newReadView[T any](ctx context.Context, c *Catalog, a Address, id SnapshotID, contract Contract[T], limits Limits, lease time.Duration, scope Scope) (*ReadView[T], error) {
	return newSelectedReadView(ctx, c, a, contract, limits, lease, scope, func(*storeState) (SnapshotID, error) { return id, nil })
}

// Selection and pin creation share a transaction so collection cannot remove
// the selected snapshot before the view owns it.
func newSelectedReadView[T any](ctx context.Context, c *Catalog, a Address, contract Contract[T], limits Limits, lease time.Duration, scope Scope, selectSnapshot func(*storeState) (SnapshotID, error)) (*ReadView[T], error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	v := &ReadView[T]{catalog: c, contract: contract, limits: limits, scope: copyJSON(scope), pin: newID(), cursorKey: newID(), cursorExpiry: time.Now().Add(5 * time.Minute), lease: lease}
	e := c.options.Store.update(ctx, func(st *storeState) error {
		id, err := selectSnapshot(st)
		if err != nil {
			return err
		}
		snapshot := st.Snapshots[id]
		if snapshot == nil || snapshot.Info.Address != a {
			return ErrNotFound
		}
		if snapshot.ContractID != contract.ID() {
			return ErrContractMismatch
		}
		v.info = copyJSON(snapshot.Info)
		v.records = copyJSON(snapshot.Records)
		snapshot.LastAccess = time.Now()
		st.Instances[addressKey(a)].LastAccess = time.Now()
		st.Pins[v.pin] = storedPin{Snapshot: id, Owner: c.owner, Expires: time.Now().Add(lease), Name: "read"}
		return nil
	})
	if e != nil {
		return nil, e
	}
	c.pins[v.pin] = lease
	return v, nil
}
func (v *ReadView[T]) Snapshot() SnapshotInfo {
	v.mu.Lock()
	defer v.mu.Unlock()
	return copyJSON(v.info)
}
func (v *ReadView[T]) check(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if v.closed {
		return ErrClosed
	}
	if e := v.catalog.check(); e != nil {
		return e
	}
	return v.catalog.options.Store.read(ctx, func(st *storeState) error {
		pin, ok := st.Pins[v.pin]
		if !ok || !pin.Expires.After(time.Now()) {
			return ErrStale
		}
		return nil
	})
}
func (v *ReadView[T]) Get(ctx context.Context, key string) (Record[T], error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var empty Record[T]
	if e := v.check(ctx); e != nil {
		return empty, e
	}
	r, ok := v.records[key]
	if !ok || !scopeAllows(v.scope, r.Scope) {
		return empty, ErrNotFound
	}
	return decodeRecord(v.contract, r)
}
func (v *ReadView[T]) query(q Query) (Scope, int, string, error) {
	scope, e := narrowScope(v.scope, q.Scope)
	if e != nil {
		return scope, 0, "", e
	}
	limit := q.Limit
	if limit == 0 {
		limit = v.limits.MaxPageSize
	}
	if limit < 1 || limit > v.limits.MaxPageSize {
		return scope, limit, "", ErrLimit
	}
	return scope, limit, digest([]any{v.info.ID, scope, q.Search, limit}), nil
}
func recordMatches(r Record[json.RawMessage], scope Scope, search string) bool {
	return scopeAllows(scope, r.Scope) && (search == "" || strings.Contains(strings.ToLower(r.Key+"\n"+r.Title+"\n"+r.Context), strings.ToLower(search)))
}
func (v *ReadView[T]) List(ctx context.Context, q Query) (Page[RecordSummary], error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := Page[RecordSummary]{Items: []RecordSummary{}}
	if e := v.check(ctx); e != nil {
		return out, e
	}
	scope, limit, query, e := v.query(q)
	if e != nil {
		return out, e
	}
	offset := 0
	var expires time.Time
	if q.Cursor != "" {
		parts := strings.Split(q.Cursor, ".")
		if len(parts) != 3 || parts[0] != v.pin {
			return out, ErrCursorExpired
		}
		payload, e := base64.RawURLEncoding.DecodeString(parts[1])
		if e != nil {
			return out, ErrCursorExpired
		}
		signature, e := base64.RawURLEncoding.DecodeString(parts[2])
		if e != nil {
			return out, ErrCursorExpired
		}
		mac := hmac.New(sha256.New, []byte(v.cursorKey))
		mac.Write(payload)
		if !hmac.Equal(signature, mac.Sum(nil)) {
			return out, ErrForbidden
		}
		var cursor pageCursor
		if json.Unmarshal(payload, &cursor) != nil || !cursor.Expires.After(time.Now()) {
			return out, ErrCursorExpired
		}
		if cursor.Query != query {
			return out, ErrForbidden
		}
		offset = cursor.Offset
		expires = cursor.Expires
	}
	keys := sortedKeys(v.records)
	matches := []string{}
	for _, key := range keys {
		if recordMatches(v.records[key], scope, q.Search) {
			matches = append(matches, key)
		}
	}
	if offset < 0 || offset > len(matches) {
		return out, ErrForbidden
	}
	end := offset + limit
	if end > len(matches) {
		end = len(matches)
	}
	for _, key := range matches[offset:end] {
		r := v.records[key]
		out.Items = append(out.Items, RecordSummary{r.ID, r.Revision, r.Key, r.Title, copyJSON(r.Scope)})
	}
	if end < len(matches) {
		if q.Cursor == "" {
			expires = time.Now().Add(5 * time.Minute)
			v.cursorExpiry = expires
		}
		payload, _ := json.Marshal(pageCursor{query, end, expires})
		mac := hmac.New(sha256.New, []byte(v.cursorKey))
		mac.Write(payload)
		out.NextCursor = v.pin + "." + base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}
	return out, nil
}
func (v *ReadView[T]) Export(ctx context.Context, q Query, consume func(Record[T]) error) error {
	if consume == nil {
		return ErrInvalidConfig
	}
	v.mu.Lock()
	if e := v.check(ctx); e != nil {
		v.mu.Unlock()
		return e
	}
	if q.Cursor != "" {
		v.mu.Unlock()
		return ErrInvalidConfig
	}
	scope, _, _, e := v.query(q)
	if e != nil {
		v.mu.Unlock()
		return e
	}
	records := []Record[json.RawMessage]{}
	for _, key := range sortedKeys(v.records) {
		r := v.records[key]
		if recordMatches(r, scope, q.Search) {
			records = append(records, r)
		}
	}
	v.mu.Unlock()
	for _, r := range records {
		if e = ctx.Err(); e != nil {
			return e
		}
		decoded, e := decodeRecord(v.contract, r)
		if e != nil {
			return e
		}
		if e = consume(decoded); e != nil {
			return e
		}
	}
	return nil
}

func (v *ReadView[T]) wireRecords(ctx context.Context) ([]Record[json.RawMessage], error) {
	records := []Record[json.RawMessage]{}
	if err := v.Export(ctx, Query{}, func(record Record[T]) error {
		wire, err := encodeRecord(v.contract, record)
		if err != nil {
			return err
		}
		records = append(records, wire)
		return nil
	}); err != nil {
		return nil, err
	}
	return records, nil
}

func (v *ReadView[T]) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	pin := v.pin
	v.mu.Unlock()
	return v.catalog.dropPin(pin)
}

// Cursor-only views use a fixed five-minute pin rather than a renewable lease.
func (v *ReadView[T]) cursorLease(ctx context.Context) error {
	c := v.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.options.Store.update(ctx, func(st *storeState) error {
		p, ok := st.Pins[v.pin]
		if !ok {
			return ErrStale
		}
		p.Expires = v.cursorExpiry
		p.Name = "cursor"
		st.Pins[v.pin] = p
		return nil
	})
	if e == nil {
		delete(c.pins, v.pin)
	}
	return e
}
