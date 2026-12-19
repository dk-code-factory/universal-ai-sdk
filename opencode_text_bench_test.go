package agents

import (
	"encoding/json"
	"strconv"
	"testing"
)

// Exercise the actual HTTP provider's decoded native-event collector, including
// per-event JSON decoding, block accumulation, optional streaming and final join.
// Network scheduling is covered by subprocess fixtures, not benchmark timing.
func BenchmarkOpenCodeNativeTextDeltas(b *testing.B) {
	for _, streaming := range []bool{false, true} {
		b.Run("stream="+strconv.FormatBool(streaming), func(b *testing.B) {
			for _, size := range []int{2048, 4096, 8192} {
				b.Run(strconv.Itoa(size), func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(size))
					raw := []byte(`{"sessionID":"ses_main","assistantMessageID":"msg_answer","ordinal":0,"delta":"x"}`)
					for iteration := 0; iteration < b.N; iteration++ {
						collector := newOpenCodeText(newNativeOutput(func(Event) {}), streaming)
						for i := 0; i < size; i++ {
							var event openCodeEventData
							if err := json.Unmarshal(raw, &event); err != nil {
								b.Fatal(err)
							}
							if err := collector.consume("session.text.delta", event); err != nil {
								b.Fatal(err)
							}
						}
						if value := collector.value(); len(value) != size {
							b.Fatal("native text lost", len(value))
						}
					}
				})
			}
		})
	}
}
