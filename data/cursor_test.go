package data

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func cursorPayload(t *testing.T, token string) pageCursor {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("invalid cursor: %q", token)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var cursor pageCursor
	if err := json.Unmarshal(raw, &cursor); err != nil {
		t.Fatal(err)
	}
	return cursor
}

func cursorWithDeadline(t *testing.T, view *ReadView[testValue], token string, expires time.Time) string {
	t.Helper()
	cursor := cursorPayload(t, token)
	cursor.Expires = expires
	raw, err := json.Marshal(cursor)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(view.cursorKey))
	mac.Write(raw)
	return view.pin + "." + base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestHostViewStartsPaginationAfterOriginalCursorDeadline(t *testing.T) {
	t.Parallel()
	_, instance := fixture(t, nil)
	publish(t, instance, "records", put("a", "A", 0), put("b", "B", 0))
	ctx := context.Background()
	view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	// Age the original cursor deadline without waiting five minutes. The host
	// view's renewable snapshot pin remains active, as in the public API probe.
	view.cursorExpiry = time.Now().Add(-time.Second)
	first, err := view.List(ctx, Query{Limit: 1})
	if err != nil || len(first.Items) != 1 || first.NextCursor == "" {
		t.Fatal(first, err)
	}
	second, err := view.List(ctx, Query{Limit: 1, Cursor: first.NextCursor})
	if err != nil || len(second.Items) != 1 || second.Items[0].Key != "b" {
		t.Fatal(second, err)
	}
}

func TestHostViewPaginationKeepsIndependentFixedDeadlines(t *testing.T) {
	t.Parallel()
	_, instance := fixture(t, nil)
	publish(t, instance, "records", put("a", "A", 0), put("b", "B", 0), put("c", "C", 0))
	ctx := context.Background()
	view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	first, err := view.List(ctx, Query{Limit: 1})
	if err != nil || first.NextCursor == "" {
		t.Fatal(first, err)
	}
	// Model a valid older pagination chain with one minute left on its lease.
	olderDeadline := time.Now().Add(time.Minute).UTC()
	older := cursorWithDeadline(t, view, first.NextCursor, olderDeadline)
	independent, err := view.List(ctx, Query{Limit: 2})
	if err != nil || independent.NextCursor == "" {
		t.Fatal(independent, err)
	}
	if !cursorPayload(t, independent.NextCursor).Expires.After(olderDeadline) {
		t.Fatal("new pagination inherited an older chain's deadline")
	}
	continued, err := view.List(ctx, Query{Limit: 1, Cursor: older})
	if err != nil || continued.NextCursor == "" || len(continued.Items) != 1 {
		t.Fatal(continued, err)
	}
	if !cursorPayload(t, continued.NextCursor).Expires.Equal(olderDeadline) {
		t.Fatal("continuation extended the original pagination lease")
	}
	last, err := view.List(ctx, Query{Limit: 2, Cursor: independent.NextCursor})
	if err != nil || len(last.Items) != 1 || last.Items[0].Key != "c" {
		t.Fatal(last, err)
	}
	expired := cursorWithDeadline(t, view, first.NextCursor, time.Now().Add(-time.Second))
	if _, err := view.List(ctx, Query{Limit: 1, Cursor: expired}); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("a new chain revived an expired cursor: %v", err)
	}
}
