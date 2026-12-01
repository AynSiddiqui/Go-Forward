// BFS traversal of file system starting from a root directory.
// It explores directories level by level.

package main

import (
	"fmt"
	"os"
	"path/filepath"
)

// breadthFirst calls f for each item in the worklist.
// Any items returned by f are added to the worklist.
// Each item is processed at most once.
func breadthFirst(f func(string) []string, worklist []string) {
	seen := make(map[string]bool)

	for len(worklist) > 0 {
		items := worklist
		worklist = nil

		for _, item := range items {
			if !seen[item] {
				seen[item] = true
				worklist = append(worklist, f(item)...)
			}
		}
	}
}

// fileSystemBFS performs BFS traversal starting at root.
func fileSystemBFS(root string) {
	breadthFirst(func(path string) []string {
		fmt.Println(path)

		info, err := os.ReadDir(path)
		if err != nil {
			// Not a directory or permission denied
			return nil
		}

		var dirs []string
		for _, entry := range info {
			if entry.IsDir() {
				dirs = append(dirs, filepath.Join(path, entry.Name()))
			}
		}
		return dirs
	}, []string{root})
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run main.go <directory>")
		return
	}

	root := os.Args[1]
	fileSystemBFS(root)
}
