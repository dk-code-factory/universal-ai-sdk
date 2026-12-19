package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestCheckpointJSONStringDecoding(t *testing.T) {
	t.Parallel()
	limits, err := (checkpointReadLimits{}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "work-001", "café", "日本語", "🌎", "a\nb", "a\"b", `a\b`, "\x00"} {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		scanner := checkpointJSONScanner{b: raw, limits: limits}
		got, err := scanner.stringValue()
		if err != nil || got != value || scanner.at != len(raw) {
			t.Fatalf("string %q decoded as %q at %d: %v", value, got, scanner.at, err)
		}
	}
}

func TestCheckpointJSONLexicalBounds(t *testing.T) {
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
			t.Parallel()

			if err := checkpointScanJSON([]byte(tc.raw), l); !errors.Is(err, tc.kind) {
				t.Fatalf("expected %v: %v", tc.kind, err)
			}
		})
	}
	for _, raw := range []string{`{"a":[true,false,null,-1.2e3]}`, `"\ud83d\ude00"`, `18446744073709551615`} {
		if err := checkpointScanJSON([]byte(raw), l); err != nil {
			t.Fatal(raw, err)
		}
	}
}

func TestCheckpointJSONReadLimitNormalization(t *testing.T) {
	t.Parallel()

	defaults, err := (checkpointReadLimits{}).normalized()
	if err != nil || defaults.MaxBytes != 64<<20 || defaults.MaxStringBytes != 64<<10 || defaults.MaxDepth != 32 || defaults.MaxValues != 4<<20 || defaults.MaxRecords != 65536 || defaults.MaxFeatures != 64 || defaults.MaxValidationBytes != 64<<30 {
		t.Fatal("unexpected defaults", defaults, err)
	}
	maximum := checkpointReadLimits{MaxBytes: 1 << 30, MaxStringBytes: 1 << 30, MaxDepth: 256, MaxValues: 1 << 30, MaxRecords: 1 << 30, MaxFeatures: 1024, MaxValidationBytes: 1 << 40}
	if got, err := maximum.normalized(); err != nil || got != maximum {
		t.Fatal("representable maximum rejected", got, err)
	}
	for _, limits := range []checkpointReadLimits{
		{MaxBytes: -1}, {MaxStringBytes: -1}, {MaxDepth: -1}, {MaxFeatures: -1},
		{MaxBytes: 1<<30 + 1}, {MaxBytes: 256, MaxStringBytes: 257}, {MaxDepth: 257},
		{MaxFeatures: 1025}, {MaxValues: 1<<30 + 1}, {MaxValues: 1, MaxRecords: 2}, {MaxValidationBytes: 1<<40 + 1},
	} {
		if _, err := limits.normalized(); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal("invalid limits accepted", limits, err)
		}
	}
}

func TestCheckpointJSONExactLexicalBoundaries(t *testing.T) {
	t.Parallel()

	limits, err := (checkpointReadLimits{}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		set  func(*checkpointReadLimits)
		raw  []string
	}{
		{"bytes", func(l *checkpointReadLimits) { l.MaxBytes = 3 }, []string{"12", "123", "1234"}},
		{"string", func(l *checkpointReadLimits) { l.MaxStringBytes = 3 }, []string{`"aa"`, `"aaa"`, `"aaaa"`}},
		{"depth", func(l *checkpointReadLimits) { l.MaxDepth = 2 }, []string{`[0]`, `[[0]]`, `[[[0]]]`}},
		{"values", func(l *checkpointReadLimits) { l.MaxValues = 3 }, []string{`[0]`, `[0,0]`, `[0,0,0]`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			l := limits
			tc.set(&l)
			for i, raw := range tc.raw {
				err := checkpointScanJSON([]byte(raw), l)
				if i < 2 && err != nil || i == 2 && !errors.Is(err, errCheckpointLimit) {
					t.Fatal("incorrect boundary", i, err)
				}
			}
		})
	}
}

func TestCheckpointEnvelopeShapeCountsAndAliases(t *testing.T) {
	t.Parallel()

	limits, err := (checkpointReadLimits{MaxFeatures: 2}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		prefix, suffix string
		limit          int
	}{
		{`{"header":{"requiredFeatures":[`, `]}}`, 2},
		{`{"header":{"content":{"categories":[`, `]}}}`, 4},
		{`{"header":{"content":{"metadataKeys":[`, `]}}}`, 256},
		{`{"hea\u0064er":{"requiredFeatures":[`, `]}}`, 2},
	} {
		for _, n := range []int{tc.limit - 1, tc.limit, tc.limit + 1} {
			raw := tc.prefix + strings.TrimSuffix(strings.Repeat(`"",`, n), ",") + tc.suffix
			err := checkpointScanEnvelopeJSON([]byte(raw), limits)
			if n <= tc.limit && err != nil || n > tc.limit && !errors.Is(err, errCheckpointLimit) {
				t.Fatal("incorrect shape count", tc.prefix, n, err)
			}
		}
	}
	for _, raw := range []string{`{"Header":{}}`, `{"header":{"RequiredFeatures":[]}}`, `{"header":{"Content":{}}}`, `{"header":{"content":{"MetadataKeys":[]}}}`, `{"header":{"content":{"metadataKeys":[]}}}`} {
		if err := checkpointScanEnvelopeJSON([]byte(raw), limits); !errors.Is(err, errCheckpointCorrupt) {
			t.Fatal("semantic alias accepted", raw, err)
		}
	}
	if err := checkpointScanEnvelopeJSON([]byte(`{"payload":{"requiredFeatures":[0,0,0]}}`), limits); err != nil {
		t.Fatal("envelope shape incorrectly applied to payload", err)
	}
}

type checkpointJSONHostileError []byte

func (checkpointJSONHostileError) Error() string { panic("external Error called") }
func (checkpointJSONHostileError) Is(error) bool { panic("external Is called") }
func (checkpointJSONHostileError) Unwrap() error { panic("external Unwrap called") }

func TestCheckpointJSONSafeErrors(t *testing.T) {
	t.Parallel()

	for _, cause := range []error{checkpointJSONHostileError("private payload"), context.Canceled, context.DeadlineExceeded} {
		err := checkpointBoundaryFailure(cause, errCheckpointInvalid, "json_boundary")
		var typed *checkpointError
		if !errors.As(err, &typed) || typed.Kind() != errCheckpointInvalid || typed.Operation() != "json_boundary" || err.Error() != "invalid checkpoint: json_boundary" {
			t.Fatal("unsafe error classification")
		}
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			if !errors.Is(err, cause) || errors.Unwrap(err) != cause {
				t.Fatal("recognized cancellation lost")
			}
		} else if errors.Unwrap(err) != nil {
			t.Fatal("external error retained")
		}
	}
	owned := checkpointFailure(errCheckpointLimit, "json_values", nil)
	if checkpointBoundaryFailure(owned, errCheckpointInvalid, "outer") != owned {
		t.Fatal("SDK error classification replaced")
	}
}

func TestCheckpointEnvelopeArrayBoundsPrecedeElementParsing(t *testing.T) {
	t.Parallel()

	limits, err := (checkpointReadLimits{}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		prefix, suffix string
		limit          int
	}{
		{`{"header":{"requiredFeatures":[`, `]}}`, limits.MaxFeatures},
		{`{"header":{"content":{"categories":[`, `]}}}`, 4},
		{`{"header":{"content":{"metadataKeys":[`, `]}}}`, 256},
	} {
		raw := []byte(tc.prefix + strings.Repeat(`"",`, tc.limit) + `INVALID` + tc.suffix)
		if err := checkpointScanEnvelopeJSON(raw, limits); !errors.Is(err, errCheckpointLimit) {
			t.Fatal("oversized member reached element parser", err)
		}
	}
}
