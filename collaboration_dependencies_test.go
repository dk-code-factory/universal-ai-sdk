package agents

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func dependencyTestLimits() collaborationDependencyLimits {
	return collaborationDependencyLimits{maxNodes: 32, maxEdges: 64, maxLabelBytes: 4096, maxTraversal: 96}
}

func dependencyTestEdge(from, to string) collaborationDependencyEdge {
	return collaborationDependencyEdge{dependent: from, prerequisite: to, condition: collaborationDependencyCompleted}
}

func TestCollaborationDependencyForwardReferencesAndDAG(t *testing.T) {
	t.Parallel()

	var empty collaborationDependencyGraph
	// Unknown B reserves a real graph endpoint, without claiming it is admitted.
	first, err := empty.stage([]collaborationDependencyEdge{dependencyTestEdge("A", "B")}, dependencyTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	batch := []collaborationDependencyEdge{
		dependencyTestEdge("B", "C"), dependencyTestEdge("A", "D"), dependencyTestEdge("D", "C"),
		{dependent: "unrelated", prerequisite: "missing", condition: collaborationDependencyFailed | collaborationDependencyCancelled},
	}
	second, err := first.stage(batch, dependencyTestLimits())
	if err != nil || len(second.edges) != 5 {
		t.Fatalf("DAG staging: graph=%v error=%v", second, err)
	}
	// An unresolved endpoint can later be the dependent that closes a cycle.
	if got, err := second.stage([]collaborationDependencyEdge{dependencyTestEdge("C", "A")}, dependencyTestLimits()); got != nil || !errors.Is(err, errCollaborationDependencyCycle) {
		t.Fatalf("forward-reference cycle: graph=%v error=%v", got, err)
	}
}

func TestCollaborationDependencyRejectsWholeBatch(t *testing.T) {
	t.Parallel()

	a, b, c := dependencyTestEdge("A", "B"), dependencyTestEdge("B", "C"), dependencyTestEdge("C", "A")
	conflicting := a
	conflicting.condition = collaborationDependencyFailed
	tests := []struct {
		name  string
		prior []collaborationDependencyEdge
		batch []collaborationDependencyEdge
		want  error
	}{
		{"self", nil, []collaborationDependencyEdge{dependencyTestEdge("A", "A")}, errCollaborationDependencyCycle},
		{"two node", []collaborationDependencyEdge{a}, []collaborationDependencyEdge{dependencyTestEdge("B", "A")}, errCollaborationDependencyCycle},
		{"batch cycle", nil, []collaborationDependencyEdge{a, b, c}, errCollaborationDependencyCycle},
		{"cross batch cycle", []collaborationDependencyEdge{a}, []collaborationDependencyEdge{b, c}, errCollaborationDependencyCycle},
		{"disconnected cycle", []collaborationDependencyEdge{dependencyTestEdge("X", "Y")}, []collaborationDependencyEdge{a, b, c}, errCollaborationDependencyCycle},
		{"batch duplicate", nil, []collaborationDependencyEdge{a, a}, errCollaborationDependencyConflict},
		{"existing duplicate", []collaborationDependencyEdge{a}, []collaborationDependencyEdge{a}, errCollaborationDependencyConflict},
		{"batch conflict", nil, []collaborationDependencyEdge{a, conflicting}, errCollaborationDependencyConflict},
		{"existing conflict", []collaborationDependencyEdge{a}, []collaborationDependencyEdge{conflicting}, errCollaborationDependencyConflict},
		{"corrupt prior cycle", []collaborationDependencyEdge{a, b, c}, nil, errCollaborationDependencyCycle},
		{"corrupt prior duplicate", []collaborationDependencyEdge{a, a}, nil, errCollaborationDependencyConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Spare capacity and a sentinel catch an append into the prior backing
			// array, including mutation beyond the receiver's visible length.
			storage := make([]collaborationDependencyEdge, len(tt.prior)+8)
			copy(storage, tt.prior)
			storage[len(storage)-1] = dependencyTestEdge("sentinel", "untouched")
			before := append([]collaborationDependencyEdge(nil), storage...)
			input := append([]collaborationDependencyEdge{}, tt.batch...)
			inputBefore := append([]collaborationDependencyEdge{}, input...)
			prior := collaborationDependencyGraph{edges: storage[:len(tt.prior)]}
			got, err := prior.stage(input, dependencyTestLimits())
			if got != nil || !errors.Is(err, tt.want) {
				t.Fatalf("graph=%v error=%v, want nil/%v", got, err, tt.want)
			}
			if !reflect.DeepEqual(storage, before) || !reflect.DeepEqual(input, inputBefore) {
				t.Fatal("failed batch mutated receiver backing storage or input")
			}
		})
	}
}

func TestCollaborationDependencyCopiesOnSuccess(t *testing.T) {
	t.Parallel()

	storage := []collaborationDependencyEdge{dependencyTestEdge("A", "B"), dependencyTestEdge("sentinel", "untouched")}
	prior := collaborationDependencyGraph{edges: storage[:1]}
	input := []collaborationDependencyEdge{dependencyTestEdge("B", "C")}
	beforeStorage := append([]collaborationDependencyEdge(nil), storage...)
	beforeInput := append([]collaborationDependencyEdge(nil), input...)
	result, err := prior.stage(input, dependencyTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(storage, beforeStorage) || !reflect.DeepEqual(input, beforeInput) {
		t.Fatal("successful stage mutated receiver backing storage or input")
	}
	want := []collaborationDependencyEdge{storage[0], input[0]}
	if !reflect.DeepEqual(result.edges, want) {
		t.Fatalf("staged edges=%v want=%v", result.edges, want)
	}
	// Mutations in either direction must not cross any slice boundary.
	result.edges[0].dependent = "result-from"
	result.edges[1].prerequisite = "result-to"
	if storage[0] != want[0] || input[0] != want[1] {
		t.Fatal("result aliases receiver or batch")
	}
	resultBefore := append([]collaborationDependencyEdge(nil), result.edges...)
	storage[0].dependent = "prior-only"
	input[0].prerequisite = "input-only"
	if !reflect.DeepEqual(result.edges, resultBefore) {
		t.Fatal("receiver or input aliases result")
	}
	copyOnly, err := result.stage(nil, dependencyTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	copyOnly.edges[0].dependent = "copy-only"
	if !reflect.DeepEqual(result.edges, resultBefore) {
		t.Fatal("empty batch did not copy receiver")
	}
	if empty, err := (collaborationDependencyGraph{}).stage(nil, dependencyTestLimits()); err != nil || empty == nil || len(empty.edges) != 0 {
		t.Fatalf("empty graph staging: graph=%v error=%v", empty, err)
	}
}

func TestCollaborationDependencyMalformedDeclarations(t *testing.T) {
	t.Parallel()

	for _, label := range []string{"", " \t\n", string([]byte{0xff}), strings.Repeat("x", 257)} {
		for _, bad := range []collaborationDependencyEdge{dependencyTestEdge(label, "valid"), dependencyTestEdge("valid", label)} {
			if got, err := (collaborationDependencyGraph{}).stage([]collaborationDependencyEdge{bad}, dependencyTestLimits()); got != nil || !errors.Is(err, errCollaborationDependencyInvalid) {
				t.Fatalf("label %q: graph=%v error=%v", label, got, err)
			}
		}
	}
	for _, mask := range []collaborationDependencyCondition{0, 8, 9, 255} {
		edge := dependencyTestEdge("A", "B")
		edge.condition = mask
		if got, err := (collaborationDependencyGraph{}).stage([]collaborationDependencyEdge{edge}, dependencyTestLimits()); got != nil || !errors.Is(err, errCollaborationDependencyInvalid) {
			t.Fatalf("condition %d: graph=%v error=%v", mask, got, err)
		}
		if got, err := (collaborationDependencyGraph{edges: []collaborationDependencyEdge{edge}}).stage(nil, dependencyTestLimits()); got != nil || !errors.Is(err, errCollaborationDependencyInvalid) {
			t.Fatalf("existing condition %d: graph=%v error=%v", mask, got, err)
		}
	}
	// Use exactly the existing SDK WorkID label convention, including UTF-8 and
	// the 256-byte boundary; no trimming or normalization changes identity.
	for _, label := range []string{strings.Repeat("x", 256), "作業", " A "} {
		if _, err := (collaborationDependencyGraph{}).stage([]collaborationDependencyEdge{dependencyTestEdge(label, "B")}, dependencyTestLimits()); err != nil {
			t.Fatalf("valid SDK label %q: %v", label, err)
		}
	}
	for mask := collaborationDependencyCondition(1); mask <= 7; mask++ {
		edge := dependencyTestEdge("A", "B")
		edge.condition = mask
		if _, err := (collaborationDependencyGraph{}).stage([]collaborationDependencyEdge{edge}, dependencyTestLimits()); err != nil {
			t.Fatalf("valid terminal mask %d: %v", mask, err)
		}
	}
}

func TestCollaborationDependencyExactBounds(t *testing.T) {
	t.Parallel()

	prior := collaborationDependencyGraph{edges: []collaborationDependencyEdge{dependencyTestEdge("A", "B")}}
	input := []collaborationDependencyEdge{dependencyTestEdge("B", "C")}
	// Both unresolved IDs and repeated endpoint label bytes count. A→B→C is
	// three nodes, two edges, four label bytes and five traversal operations.
	exact := collaborationDependencyLimits{maxNodes: 3, maxEdges: 2, maxLabelBytes: 4, maxTraversal: 5}
	if _, err := prior.stage(input, exact); err != nil {
		t.Fatalf("exact limits: %v", err)
	}
	for _, field := range []string{"nodes", "edges", "bytes", "traversal"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			limits := exact
			switch field {
			case "nodes":
				limits.maxNodes--
			case "edges":
				limits.maxEdges--
			case "bytes":
				limits.maxLabelBytes--
			case "traversal":
				limits.maxTraversal--
			}
			if got, err := prior.stage(input, limits); got != nil || !errors.Is(err, errCollaborationDependencyLimit) {
				t.Fatalf("graph=%v error=%v", got, err)
			}
		})
	}
	// Limits apply to the existing graph too, before publishing a no-op update.
	for _, limits := range []collaborationDependencyLimits{
		{1, 2, 4, 5}, {3, 1, 4, 5}, {3, 2, 3, 5}, {3, 2, 4, 4},
	} {
		full := collaborationDependencyGraph{edges: append(append([]collaborationDependencyEdge(nil), prior.edges...), input...)}
		if got, err := full.stage(nil, limits); got != nil || !errors.Is(err, errCollaborationDependencyLimit) {
			t.Fatalf("over-limit existing graph: graph=%v error=%v limits=%v", got, err, limits)
		}
	}
	for _, value := range []int{0, -1} {
		for field := 0; field < 4; field++ {
			limits := exact
			fields := []*int{&limits.maxNodes, &limits.maxEdges, &limits.maxLabelBytes, &limits.maxTraversal}
			*fields[field] = value
			if got, err := (collaborationDependencyGraph{}).stage(nil, limits); got != nil || !errors.Is(err, errCollaborationDependencyLimit) {
				t.Fatalf("invalid limits %v: graph=%v error=%v", limits, got, err)
			}
		}
	}
}

func TestCollaborationDependencyDeepChainAndDisconnectedTraversal(t *testing.T) {
	t.Parallel()

	const count = 2048
	edges := make([]collaborationDependencyEdge, count)
	bytes := 0
	for i := range edges {
		edges[i] = dependencyTestEdge(fmt.Sprintf("node-%d", i), fmt.Sprintf("node-%d", i+1))
		bytes += len(edges[i].dependent) + len(edges[i].prerequisite)
	}
	limits := collaborationDependencyLimits{maxNodes: count + 1, maxEdges: count + 1, maxLabelBytes: bytes + 64, maxTraversal: 2*count + 2}
	graph, err := (collaborationDependencyGraph{}).stage(edges, limits)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := graph.stage([]collaborationDependencyEdge{dependencyTestEdge(fmt.Sprintf("node-%d", count), "node-0")}, limits); got != nil || !errors.Is(err, errCollaborationDependencyCycle) {
		t.Fatalf("deep cycle: graph=%v error=%v", got, err)
	}
	// Shared prerequisites and disconnected roots must count exactly once per
	// node and edge regardless of whether a node was already fully visited.
	disconnected := []collaborationDependencyEdge{dependencyTestEdge("A", "C"), dependencyTestEdge("B", "C"), dependencyTestEdge("D", "E")}
	limits = collaborationDependencyLimits{maxNodes: 5, maxEdges: 3, maxLabelBytes: 6, maxTraversal: 8}
	if _, err := (collaborationDependencyGraph{}).stage(disconnected, limits); err != nil {
		t.Fatalf("disconnected exact traversal: %v", err)
	}
	limits.maxTraversal--
	if got, err := (collaborationDependencyGraph{}).stage(disconnected, limits); got != nil || !errors.Is(err, errCollaborationDependencyLimit) {
		t.Fatalf("disconnected traversal overflow: graph=%v error=%v", got, err)
	}
}

func TestCollaborationDependencyConcurrentIndependentStages(t *testing.T) {
	t.Parallel()

	prior := collaborationDependencyGraph{edges: []collaborationDependencyEdge{dependencyTestEdge("A", "B")}}
	for i := 0; i < 16; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			result, err := prior.stage([]collaborationDependencyEdge{dependencyTestEdge("B", "C")}, dependencyTestLimits())
			if err != nil {
				t.Fatal(err)
			}
			result.edges[0].dependent = "private-result"
			if prior.edges[0] != dependencyTestEdge("A", "B") {
				t.Fatal("staging changed shared input")
			}
		})
	}
}
