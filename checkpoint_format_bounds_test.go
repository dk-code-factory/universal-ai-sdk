package agents

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"testing"
)

func checkpointBoundLabels(n int) []string {
	labels := make([]string, n)
	for i := range labels {
		labels[i] = fmt.Sprintf("label-%03d", i)
	}
	return labels
}

func TestCheckpointEnvelopeArrayBoundsBeforeTypedAllocation(t *testing.T) {
	codec := checkpointTestCodec(t, checkpointReadLimits{})
	for _, tc := range []struct {
		name string
		edit func(*checkpointEnvelope)
	}{
		{"features", func(e *checkpointEnvelope) { e.Header.RequiredFeatures = make([]string, 1<<18) }},
		{"categories", func(e *checkpointEnvelope) { e.Header.Content.Categories = make([]string, 1<<18) }},
		{"metadata-keys", func(e *checkpointEnvelope) { e.Header.Content.MetadataKeys = make([]string, 1<<18) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := checkpointTestAlter(t, codec, tc.edit, true)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := codec.decode(bytes.NewReader(raw))
			runtime.ReadMemStats(&after)
			var typed *checkpointError
			if !errors.Is(err, errCheckpointLimit) || !errors.As(err, &typed) || typed.Operation() != "json_array_items" {
				t.Fatal("field bound did not reject before typed decoding", err)
			}
			// The bounded whole-artifact read allocates a few MiB for this 0.75 MiB
			// input. Growing the forbidden []string alone adds well over 8 MiB.
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 8<<20 {
				t.Fatalf("oversized field allocated typed storage: %d bytes", allocated)
			}
		})
	}
	for _, alias := range []string{"Header", "HEADER"} {
		raw := bytes.Replace(checkpointTestCandidate(t).bytes, []byte(`"header":`), []byte(`"`+alias+`":`), 1)
		if _, err := codec.decode(bytes.NewReader(raw)); !errors.Is(err, errCheckpointCorrupt) {
			t.Fatal("semantic alias bypassed preflight", alias, err)
		}
	}
}

func TestCheckpointFormatCountLimitsAtBoundaries(t *testing.T) {
	for _, n := range []int{63, 64, 65} {
		t.Run(fmt.Sprintf("schema-features-%d", n), func(t *testing.T) {
			schema := checkpointTestSchema()
			schema.features, schema.requiredFeatures = checkpointBoundLabels(n), nil
			_, err := newCheckpointCodec(schema, checkpointReadLimits{})
			if (err == nil) != (n <= 64) {
				t.Fatal("schema feature limit", n, err)
			}
		})
		t.Run(fmt.Sprintf("schema-required-%d", n), func(t *testing.T) {
			schema := checkpointTestSchema()
			schema.features, schema.requiredFeatures = checkpointBoundLabels(64), checkpointBoundLabels(n)
			_, err := newCheckpointCodec(schema, checkpointReadLimits{})
			if (err == nil) != (n <= 64) {
				t.Fatal("schema required feature limit", n, err)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		limit int
		edit  func(*checkpointEnvelope, int)
	}{
		{"features", 64, func(e *checkpointEnvelope, n int) { e.Header.RequiredFeatures = checkpointBoundLabels(n) }},
		{"categories", 4, func(e *checkpointEnvelope, n int) {
			e.Header.Content.Categories = []string{"handoff", "metadata", "reports", "work_messages", "zz-unsupported"}[:n]
		}},
		{"metadata-keys", 256, func(e *checkpointEnvelope, n int) {
			e.Header.Content.Categories = []string{"metadata"}
			e.Header.Content.MetadataKeys = checkpointBoundLabels(n)
		}},
	} {
		for _, n := range []int{tc.limit - 1, tc.limit, tc.limit + 1} {
			t.Run(fmt.Sprintf("%s-%d", tc.name, n), func(t *testing.T) {
				schema := checkpointTestSchema()
				if tc.name == "features" {
					schema.features, schema.requiredFeatures = checkpointBoundLabels(tc.limit), nil
				}
				codec, err := newCheckpointCodec(schema, checkpointReadLimits{})
				if err != nil {
					t.Fatal(err)
				}
				raw := checkpointTestAlter(t, codec, func(e *checkpointEnvelope) { tc.edit(e, n) }, true)
				_, err = codec.decode(bytes.NewReader(raw))
				if n <= tc.limit && err != nil || n > tc.limit && !errors.Is(err, errCheckpointLimit) {
					t.Fatal("runtime header count limit", n, err)
				}
				var envelope checkpointEnvelope
				if err := json.Unmarshal(raw, &envelope); err != nil {
					t.Fatal(err)
				}
				_, err = codec.encode(envelope.Header, envelope.Payload)
				if (err == nil) != (n <= tc.limit) {
					t.Fatal("encode header count limit", n, err)
				}
			})
		}
	}
}

func TestCheckpointRuntimeRecordLimit(t *testing.T) {
	for _, n := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("records-%d", n), func(t *testing.T) {
			schema := checkpointTestSchema()
			schema.canonicalize = func(json.RawMessage, checkpointReadLimits) (json.RawMessage, uint64, error) {
				return json.RawMessage(`{}`), n, nil
			}
			codec, err := newCheckpointCodec(schema, checkpointReadLimits{MaxRecords: 2})
			if err != nil {
				t.Fatal(err)
			}
			candidate, err := codec.encode(checkpointTestHeader("checkpoint-1", 1), []byte(`{}`))
			if n > 2 {
				if !errors.Is(err, errCheckpointLimit) {
					t.Fatal("schema record count exceeded bound", err)
				}
				if _, err = codec.decode(bytes.NewReader(checkpointTestCandidate(t).bytes)); !errors.Is(err, errCheckpointLimit) {
					t.Fatal("decoded schema record count exceeded bound", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err = codec.decode(bytes.NewReader(candidate.bytes)); err != nil {
				t.Fatal("valid record boundary rejected", err)
			}
			raw := checkpointTestAlter(t, codec, func(e *checkpointEnvelope) { e.Header.Records = 3 }, true)
			if _, err = codec.decode(bytes.NewReader(raw)); !errors.Is(err, errCheckpointInvalid) {
				t.Fatal("oversized header record count accepted", err)
			}
		})
	}
}

func TestCheckpointDecodeRejectsLexicalPayloadBeforeSchema(t *testing.T) {
	for _, raw := range []string{
		`{"origin":"origin-1","origin":"origin-1","work":[]}`,
		`{"origin":"` + string(bytes.Repeat([]byte{'x'}, 257)) + `","work":[]}`,
	} {
		calls := 0
		schema := checkpointTestSchema()
		canonicalize := schema.canonicalize
		schema.canonicalize = func(raw json.RawMessage, limits checkpointReadLimits) (json.RawMessage, uint64, error) {
			calls++
			return canonicalize(raw, limits)
		}
		codec, err := newCheckpointCodec(schema, checkpointReadLimits{MaxStringBytes: 256})
		if err != nil {
			t.Fatal(err)
		}
		artifact := checkpointTestAlter(t, codec, func(e *checkpointEnvelope) {
			e.Payload = json.RawMessage(raw)
			e.Header.PayloadBytes, e.Header.Records = uint64(len(raw)), 0
			e.Header.PayloadDigest = checkpointDigest(e.Payload)
		}, true)
		if _, err := codec.decode(bytes.NewReader(artifact)); err == nil || calls != 0 {
			t.Fatal("invalid lexical payload reached schema", err, calls)
		}
	}
}
