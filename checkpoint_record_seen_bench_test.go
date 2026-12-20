package agents

import (
	"fmt"
	"testing"
)

func BenchmarkCheckpointObservationIdentityIndex(b *testing.B) {
	for _, fixture := range []string{"Physical", "Mixed"} {
		b.Run(fixture, func(b *testing.B) {
			rows := checkpointGraphFixture()
			rows = append(rows, checkpointGraphFixtureRecord("physical", "physical-a"))
			kinds := []string{"physical"}
			if fixture == "Mixed" {
				kinds = []string{"delivery", "report", "status", "physical", "fence", "effect", "policy"}
			}
			for i := range 500 {
				kind := kinds[i%len(kinds)]
				row, err := checkpointCopyData(*checkpointGraphRow(rows, kind), 1<<20)
				if err != nil {
					b.Fatal(err)
				}
				row.ID = fmt.Sprintf("observation-%03d", i)
				rows = append(rows, row)
			}
			content, limits := checkpointContentConfiguration{}, checkpointReadLimits{}
			if err := checkpointValidateRecordCut(rows, content, limits); err != nil {
				b.Fatal(err)
			}
			trusted := checkpointValidatedCut{rows: map[checkpointReference]checkpointStateRecord{}, bytes: map[checkpointReference]uint64{}}
			for _, row := range rows {
				key := checkpointReference{row.Kind, row.ID, row.Version}
				trusted.rows[key] = row
				size, err := checkpointGraphRecordBytes(row)
				if err != nil {
					b.Fatal(err)
				}
				trusted.bytes[key] = size
			}
			for _, reuse := range []bool{false, true} {
				name := "Untrusted"
				var cuts []checkpointValidatedCut
				if reuse {
					name, cuts = "Trusted", []checkpointValidatedCut{trusted}
				}
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := checkpointBuildIdentityIndex(rows, content, limits, cuts...); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
