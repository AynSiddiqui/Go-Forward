package main

import (
	"fmt"
	"log"
)

type tree struct {
	value       int
	left, right *tree
}

func add(t *tree, v int) *tree {
	if t == nil {
		return &tree{value: v}
	}
	if v <= t.value {
		t.left = add(t.left, v)
	} else {
		t.right = add(t.right, v)
	}
	return t
}

// appendValues performs an in-order traversal of the tree
// and appends the values to the slice, returning the updated slice.
func appendValues(values []int, t *tree) []int {
	if t != nil {
		values = appendValues(values, t.left)
		values = append(values, t.value)
		log.Print(t.value)
		values = appendValues(values, t.right)
	}
	return values
}

func Sort(values []int) {
	var root *tree

	for _, v := range values {
		root = add(root, v)
	}

	// Collect the sorted values by in-order traversal.
	// values[:0] means reuse the original slice (length 0, same capacity)
	appendValues(values[:0], root)
	fmt.Println("After:", values)
}

func main() {
	data := []int{7, 3, 9, 1, 4, 8, 2}
	fmt.Println("Original:", data)

	Sort(data)

}
