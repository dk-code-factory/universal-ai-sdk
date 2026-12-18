package agents

import "testing"

func BenchmarkCollaborationCatalog(b *testing.B) {
	operations := ConnectionOperations()
	if _, err := newCollaborationCatalog(operations); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := newCollaborationCatalog(operations); err != nil {
			b.Fatal(err)
		}
	}
}
