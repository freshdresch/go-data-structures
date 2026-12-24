package rangemap_test

import (
	"fmt"
	"slices"

	"github.com/freshdresch/go-data-structures/rangemap"
)

func ExampleMap_Set() {
	var shifts rangemap.Map[int, string]
	shifts.Set(0, 24, "Ana")
	shifts.Set(9, 17, "Ben")
	shifts.Delete(12, 13)
	for hours, name := range shifts.All() {
		fmt.Println(hours.Low, hours.High, name)
	}

	shifts.Set(9, 17, "Ana")
	fmt.Println(shifts.Len())
	// Output:
	// 0 9 Ana
	// 9 12 Ben
	// 13 17 Ben
	// 17 24 Ana
	// 1
}

func ExampleMap_Gaps() {
	var received rangemap.Map[int64, struct{}]
	receive := func(offset, length int64) {
		received.Set(offset, offset+length, struct{}{})
	}
	receive(0, 1000)
	receive(3000, 1000)
	receive(1000, 500)
	receive(5000, 1000)

	for missing := range received.Gaps(0, 6000) {
		fmt.Println(missing.Low, missing.High)
	}
	// Output:
	// 1500 3000
	// 4000 5000
}

func ExampleMap_Gaps_reassembly() {
	type chunk struct {
		data  string
		first int64
	}
	var pending rangemap.Map[int64, *chunk]
	var firstUndelivered int64

	receive := func(offset int64, data string) {
		piece := &chunk{data: data, first: offset}
		// Raising the low bound also drops data that was delivered before.
		gaps := pending.Gaps(max(offset, firstUndelivered), offset+int64(len(data)))
		for _, gap := range slices.Collect(gaps) {
			pending.Set(gap.Low, gap.High, piece)
		}
		for {
			span, next, found := pending.Find(firstUndelivered)
			if !found {
				return
			}
			fmt.Printf("%q\n", next.data[span.Low-next.first:span.High-next.first])
			pending.Delete(span.Low, span.High)
			firstUndelivered = span.High
		}
	}
	receive(6, "world")
	receive(8, "RLD!!")
	receive(0, "hello ")
	receive(0, "HELLO ")
	fmt.Println(pending.Len())
	// Output:
	// "hello "
	// "world"
	// "!!"
	// 0
}

func ExampleMap_Overlapping() {
	var owners rangemap.Map[int, string]
	owners.Set(0, 10, "Ana")
	owners.Set(10, 20, "Ben")

	low, high := 5, 15
	for span, owner := range owners.Overlapping(low, high) {
		fmt.Println("release", owner, max(span.Low, low), min(span.High, high))
	}
	owners.Set(low, high, "Cleo")
	// Output:
	// release Ana 5 10
	// release Ben 10 15
}

func ExampleMap_Delete_foundInLoop() {
	var leases rangemap.Map[int, string]
	leases.Set(0, 10, "active")
	leases.Set(10, 20, "expired")
	leases.Set(30, 40, "expired")

	var expired []rangemap.Range[int]
	for span, state := range leases.All() {
		if state == "expired" {
			expired = append(expired, span)
		}
	}
	for _, span := range expired {
		leases.Delete(span.Low, span.High)
	}

	for span, state := range leases.All() {
		fmt.Println(span.Low, span.High, state)
	}
	// Output: 0 10 active
}
