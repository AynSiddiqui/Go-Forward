package main

import "fmt"

func main() {
	// Block 1: Demonstrating when elements are stored in a new backing array
	// This happens when we exceed the capacity of the original slice
	arr1 := [5]int{1, 2, 3, 4, 5}
	s1 := arr1[1:2] // slice from index 1 to 2 (length=1, capacity=4)

	fmt.Println("Block 1 - Exceeding capacity:")
	fmt.Println("Initial slice:", s1)
	fmt.Println("Length:", len(s1))
	fmt.Println("Capacity:", cap(s1))

	s1 = append(s1, 99, 98, 97, 96) // modifies underlying array

	fmt.Println("After append:", s1)
	fmt.Println("Array:", arr1) // original array is NOT fully updated
	fmt.Println(&arr1[4])

	if &s1[4] == &arr1[4] {
		fmt.Println("96 is stored in the original array")
	} else {
		fmt.Println("96 is stored in a new backing array (not the original)")
	}

	fmt.Println()

	// Block 2: Demonstrating when elements are stored in the original array
	// This happens when we don't exceed the capacity of the original slice
	arr2 := [5]int{1, 2, 3, 4, 5}
	s2 := arr2[1:4] // slice from index 1 to 4 (length=3, capacity=4)

	fmt.Println("Block 2 - Within capacity:")
	fmt.Println("Initial slice:", s2)
	fmt.Println("Length:", len(s2))
	fmt.Println("Capacity:", cap(s2))

	s2 = append(s2, 96) // within capacity, modifies underlying array

	fmt.Println("After append:", s2)
	fmt.Println("Array:", arr2) // original array IS updated
	fmt.Println(&arr2[4])

	if &s2[3] == &arr2[4] {
		fmt.Println("96 is stored in the original array")
	} else {
		fmt.Println("96 is stored in a new backing array (not the original)")
	}
}
