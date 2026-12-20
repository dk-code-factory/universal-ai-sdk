package agents

import (
	"errors"
	"testing"
)

func TestCheckpointGraphRecordIdentityBoundaries(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"delivery", "report", "status", "physical", "fence", "effect", "policy"} {
		t.Run(kind, func(t *testing.T) {
			rows := checkpointGraphFixture()
			rows = append(rows, checkpointGraphFixtureRecord("physical", "physical-a"))
			checkpointGraphCheck(t, rows, true)
			trusted := checkpointValidatedCut{rows: map[checkpointReference]checkpointStateRecord{}, bytes: map[checkpointReference]uint64{}}
			for _, row := range rows {
				key := checkpointReference{row.Kind, row.ID, row.Version}
				trusted.rows[key] = row
				var err error
				trusted.bytes[key], err = checkpointGraphRecordBytes(row)
				journalError(t, err, nil)
			}
			duplicate, err := checkpointCopyData(*checkpointGraphRow(rows, kind), 1<<20)
			journalError(t, err, nil)
			for _, reuse := range []bool{false, true} {
				var cuts []checkpointValidatedCut
				if reuse {
					cuts = []checkpointValidatedCut{trusted}
				}
				check := func(limits checkpointReadLimits, want error, operation string) {
					t.Helper()
					_, err := checkpointBuildIdentityIndex(append(rows, duplicate), checkpointContentConfiguration{}, limits, cuts...)
					var failure *checkpointError
					if !errors.Is(err, want) || !errors.As(err, &failure) || failure.Operation() != operation {
						t.Fatalf("trusted=%v: want %s, got %v", reuse, operation, err)
					}
				}
				check(checkpointReadLimits{}, errCheckpointInvalid, "graph_identity")
				index, err := checkpointBuildIdentityIndex(rows, checkpointContentConfiguration{}, checkpointReadLimits{}, cuts...)
				journalError(t, err, nil)
				check(checkpointReadLimits{MaxValidationBytes: index.validationBytes}, errCheckpointLimit, "graph_bytes")
			}
			// These observations may share owner fields when their record IDs differ.
			duplicate.ID += "-next"
			checkpointGraphCheck(t, append(rows, duplicate), true)
		})
	}
	// A transformed owner key must still be checked when it equals its record ID.
	rows := checkpointGraphFixture()
	metadata := checkpointGraphRow(rows, "metadata")
	metadata.ID = metadata.Metadata.Participant
	duplicate, err := checkpointCopyData(*metadata, 1<<20)
	journalError(t, err, nil)
	duplicate.ID += "-other"
	_, err = checkpointBuildIdentityIndex(append(rows, duplicate), checkpointContentConfiguration{}, checkpointReadLimits{})
	var failure *checkpointError
	if !errors.Is(err, errCheckpointInvalid) || !errors.As(err, &failure) || failure.Operation() != "graph_owner_identity" {
		t.Fatalf("transformed owner key collision: %v", err)
	}
}
