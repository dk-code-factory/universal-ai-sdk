package agents

import (
	"fmt"
	"testing"
)

func BenchmarkCheckpointIdentityIndex(b *testing.B) {
	rows := []checkpointStateRecord{checkpointFixture("participant")}
	for i := range 500 {
		id := fmt.Sprintf("work-%03d", i)
		work, assignment := checkpointFixture("work"), checkpointFixture("assignment")
		work.ID, work.Work.WorkID = id, id
		assignment.ID, assignment.Assignment.WorkID = id, id
		assignment.Assignment.AssignmentID, assignment.Assignment.TaskID = "slot-"+id, "task-"+id
		rows = append(rows, work, assignment)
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
}
