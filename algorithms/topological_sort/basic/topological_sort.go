package main

import (
	"fmt"
	"sort"
)

// prereqs maps each course to the courses it depends on.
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
	order := topoSort(prereqs)

	for i, course := range order {
		fmt.Printf("%2d:\t%s\n", i+1, course)
	}
}

func topoSort(graph map[string][]string) []string {

	var order []string
	visited := make(map[string]bool)

	// visitAll recursively visits nodes using DFS.
	var visitAll func(items []string)

	visitAll = func(items []string) {
		for _, item := range items {

			// If not yet visited, explore it
			if !visited[item] {
				visited[item] = true

				// Visit prerequisites first (DFS)
				visitAll(graph[item])

				// Then append the course
				order = append(order, item)
			}
		}
	}

	// To ensure deterministic output,
	// collect and sort keys before traversal.
	var keys []string
	for key := range graph {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	// Begin DFS traversal
	visitAll(keys)

	return order
}
