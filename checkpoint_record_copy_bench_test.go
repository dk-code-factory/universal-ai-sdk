package agents

import "testing"

func BenchmarkCheckpointCopyData(b *testing.B) {
	record := checkpointStateRecord{Kind: "participant", ID: "worker", Version: 1, Participant: &checkpointParticipantRecord{
		Participant: "worker", AgentID: "agent-001", RootAgentID: "agent-001", Role: "participant", Current: true,
		Operations: []string{"inspect", "progress", "completion"},
	}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := checkpointCopyData(record, 1<<20); err != nil {
			b.Fatal(err)
		}
	}
}
