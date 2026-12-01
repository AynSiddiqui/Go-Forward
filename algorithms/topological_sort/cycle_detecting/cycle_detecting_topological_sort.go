// Topological Sort with Cycle Detection using DFS.
// If a cycle exists, the program reports it and exits.

package main

import (
	"fmt"
	"os"
)

// prereqs maps courses to their prerequisites.
var prereqs = map[string][]string{
	"algorithms":            {"data structures"},
	"calculus":              {"linear algebra"},
	"compilers":             {"data structures", "formal languages", "computer organization"},
	"data structures":       {"discrete math"},
	"databases":             {"data structures"},
	"discrete math":         {"intro to programming"},
	"formal languages":      {"discrete math"},
	"networks":              {"operating systems"},
	"operating systems":     {"data structures", "computer organization"},
	"programming languages": {"data structures", "computer organization"},
}

func main() {
	order, err := topoSortWithCycle(prereqs)
	if err != nil {
		fmt.Println("Error:", err)
		os.Exit(1)
	}

	for i, course := range order {
		fmt.Printf("%2d:\t%s\n", i+1, course)
	}
}

// topoSortWithCycle performs a topological sort.
// Returns an error if a cycle is detected.
func topoSortWithCycle(graph map[string][]string) ([]string, error) {

	order := []string{}

	// state tracking:
	// 0 = unvisited
	// 1 = visiting (currently in recursion stack)
	// 2 = visited (done)
	state := make(map[string]int)

	// stack keeps track of recursion path (for reporting cycle)
	stack := []string{}

	var visit func(string) error

	visit = func(node string) error {

		switch state[node] {
		case 1:
			// cycle detected
			cycle := append(stack, node)
			return fmt.Errorf("cycle detected: %v", cycle)
		case 2:
			return nil
		}

		state[node] = 1
		stack = append(stack, node)

		for _, dep := range graph[node] {
			if err := visit(dep); err != nil {
				return err
			}
		}

		state[node] = 2
		stack = stack[:len(stack)-1]

		order = append(order, node)
		return nil
	}

	for node := range graph {
		if state[node] == 0 {
			if err := visit(node); err != nil {
				return nil, err
			}
		}
	}

	return order, nil
}
