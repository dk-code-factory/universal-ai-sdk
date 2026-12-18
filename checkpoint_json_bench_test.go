package agents

import (
	"bytes"
	"testing"
)

func BenchmarkCheckpointScanJSON(b *testing.B) {
	row := []byte(`{"kind":"work","id":"work-001","version":1,"work":{"status":"completed","goal":"Verify checkpoint recovery","participant":"worker"}}`)
	raw := append([]byte{'['}, bytes.Repeat(append(row, ','), 64)...)
	raw[len(raw)-1] = ']'
	limits, err := (checkpointReadLimits{}).normalized()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := checkpointScanJSON(raw, limits); err != nil {
			b.Fatal(err)
		}
	}
}
