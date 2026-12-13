package agents

import (
	"errors"
	"strings"
)

// These primitives only stage dependency declarations. The Collaboration owner
// must later check revisions, admission, host-authoritative status and physical
// settlement before publishing a graph or making work eligible. No graph node
// represents an admitted work record: either endpoint may be unresolved.
type collaborationDependencyCondition uint8

const (
	collaborationDependencyCompleted collaborationDependencyCondition = 1 << iota
	collaborationDependencyFailed
	collaborationDependencyCancelled
)

// A nonzero mask declares acceptable terminal statuses. Every eventual condition
// evaluation must also require actual settlement; this module evaluates neither.
type collaborationDependencyEdge struct {
	dependent, prerequisite string
	condition               collaborationDependencyCondition
}

// Keep the graph free of status, assignment and scheduling state. Its owner must
// serialize access (eventually under h.mu); staging never changes its edge slice.
type collaborationDependencyGraph struct {
	edges []collaborationDependencyEdge
}

type collaborationDependencyLimits struct {
	maxNodes, maxEdges int
	// Label bytes count both endpoint occurrences of every stored edge, including
	// repeated labels. This bounds retained label data without assuming interning.
	maxLabelBytes int
	// Traversal counts each DFS node entry and each examined edge once. Thus a
	// complete acyclic validation costs exactly distinct endpoints + edges.
	maxTraversal int
}

var (
	errCollaborationDependencyInvalid  = errors.New("invalid dependency declaration")
	errCollaborationDependencyConflict = errors.New("duplicate or conflicting dependency edge")
	errCollaborationDependencyCycle    = errors.New("dependency cycle")
	errCollaborationDependencyLimit    = errors.New("dependency graph limit")
)

// stage validates the entire existing graph plus batch, including unresolved
// forward references. Success returns independent edge storage; failure returns
// nil and leaves the receiver and batch untouched. Even an empty batch validates
// and copies the receiver. The caller must publish the result only after its
// other transaction checks succeed. There are no callbacks or internal locks.
func (g collaborationDependencyGraph) stage(batch []collaborationDependencyEdge, limits collaborationDependencyLimits) (*collaborationDependencyGraph, error) {
	if limits.maxNodes <= 0 || limits.maxEdges <= 0 || limits.maxLabelBytes <= 0 || limits.maxTraversal <= 0 {
		return nil, errCollaborationDependencyLimit
	}
	// Subtraction avoids overflow and rejects before allocating a combined slice.
	if len(g.edges) > limits.maxEdges || len(batch) > limits.maxEdges-len(g.edges) {
		return nil, errCollaborationDependencyLimit
	}
	nodes := make(map[string]int)
	var adjacency [][]int
	seen := make(map[[2]string]struct{})
	remainingBytes := limits.maxLabelBytes
	for _, edges := range [][]collaborationDependencyEdge{g.edges, batch} {
		for _, edge := range edges {
			const valid = collaborationDependencyCompleted | collaborationDependencyFailed | collaborationDependencyCancelled
			if !peerName(edge.dependent) || !peerName(edge.prerequisite) || edge.condition == 0 || edge.condition&^valid != 0 {
				return nil, errCollaborationDependencyInvalid
			}
			if edge.dependent == edge.prerequisite {
				return nil, errCollaborationDependencyCycle
			}
			key := [2]string{edge.dependent, edge.prerequisite}
			if _, exists := seen[key]; exists {
				// An identical repeat is rejected too, rather than silently charging
				// another slot or treating an altered condition as an update.
				return nil, errCollaborationDependencyConflict
			}
			if len(edge.dependent) > remainingBytes || len(edge.prerequisite) > remainingBytes-len(edge.dependent) {
				return nil, errCollaborationDependencyLimit
			}
			remainingBytes -= len(edge.dependent) + len(edge.prerequisite)
			seen[key] = struct{}{}
			for _, label := range []string{edge.dependent, edge.prerequisite} {
				if _, exists := nodes[label]; !exists {
					if len(nodes) >= limits.maxNodes {
						return nil, errCollaborationDependencyLimit
					}
					nodes[label] = len(nodes)
					adjacency = append(adjacency, nil)
				}
			}
			from, to := nodes[edge.dependent], nodes[edge.prerequisite]
			adjacency[from] = append(adjacency[from], to)
		}
	}

	// Iterative DFS also bounds stack memory by maxNodes, rather than growing the
	// Go call stack with an adversarial chain. Root order follows input admission
	// order, so neither traversal cost nor errors depend on map iteration order.
	type frame struct{ node, next int }
	colors := make([]uint8, len(nodes)) // 0 unseen, 1 active, 2 finished
	var stack []frame
	remainingTraversal := limits.maxTraversal
	for root := range adjacency {
		if colors[root] != 0 {
			continue
		}
		if remainingTraversal == 0 {
			return nil, errCollaborationDependencyLimit
		}
		remainingTraversal--
		colors[root] = 1
		stack = append(stack, frame{node: root})
		for len(stack) != 0 {
			top := &stack[len(stack)-1]
			if top.next == len(adjacency[top.node]) {
				colors[top.node] = 2
				stack = stack[:len(stack)-1]
				continue
			}
			if remainingTraversal == 0 {
				return nil, errCollaborationDependencyLimit
			}
			remainingTraversal--
			next := adjacency[top.node][top.next]
			top.next++
			if colors[next] == 1 {
				return nil, errCollaborationDependencyCycle
			}
			if colors[next] == 0 {
				if remainingTraversal == 0 {
					return nil, errCollaborationDependencyLimit
				}
				remainingTraversal--
				colors[next] = 1
				stack = append(stack, frame{node: next})
			}
		}
	}

	out := &collaborationDependencyGraph{edges: make([]collaborationDependencyEdge, len(g.edges)+len(batch))}
	copy(out.edges, g.edges)
	copy(out.edges[len(g.edges):], batch)
	for i := range out.edges {
		// A bounded label can be a substring of a much larger input. Own its
		// bytes so retaining the validated graph cannot retain that input too.
		out.edges[i].dependent = strings.Clone(out.edges[i].dependent)
		out.edges[i].prerequisite = strings.Clone(out.edges[i].prerequisite)
	}
	return out, nil
}
