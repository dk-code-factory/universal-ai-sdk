package agents

import (
	"fmt"
	"testing"
)

func BenchmarkCheckpointJournalApply(b *testing.B) {
	rows := []checkpointStateRecord{checkpointFixture("participant")}
	for i := range 500 {
		id := fmt.Sprintf("work-%03d", i)
		work, assignment := checkpointFixture("work"), checkpointFixture("assignment")
		work.ID, work.Work.WorkID = id, id
		assignment.ID, assignment.Assignment.WorkID = id, id
		assignment.Assignment.AssignmentID, assignment.Assignment.TaskID = "slot-"+id, "task-"+id
		rows = append(rows, work, assignment)
	}
	if err := checkpointValidateRecordCut(rows, checkpointContentConfiguration{}, checkpointReadLimits{}); err != nil {
		b.Fatal(err)
	}
	before, after := rows[1], rows[1]
	after.Version++
	for _, tc := range []struct {
		name    string
		changes []checkpointJournalChange
	}{
		{name: "Audit"},
		{name: "Update", changes: []checkpointJournalChange{{Before: &before, After: &after}}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			result, err := checkpointJournalApply(rows, tc.changes, 128)
			if err != nil {
				b.Fatal(err)
			}
			if err := checkpointValidateRecordCut(result, checkpointContentConfiguration{}, checkpointReadLimits{}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := checkpointJournalApply(rows, tc.changes, 128); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
