package intervalmap_test

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

func ExampleMap_Containing() {
	var rules intervalmap.Map[uint32, string]
	// The end of a range is one past its last port, which needs more than 16 bits for 65535.
	allow := func(first, last uint16, rule string) {
		rules.Set(uint32(first), uint32(last)+1, rule)
	}
	allow(0, 1023, "system")
	allow(443, 443, "https")
	allow(1024, 65535, "user")

	for _, port := range []uint16{443, 65535} {
		for ports, rule := range rules.Containing(uint32(port)) {
			fmt.Println(port, rule, ports.Low, ports.High-1)
		}
	}
	// Output:
	// 443 system 0 1023
	// 443 https 443 443
	// 65535 user 1024 65535
}

func ExampleMap_Set_severalValues() {
	var rules intervalmap.Map[uint32, []string]
	add := func(low, high uint32, rule string) {
		current, _ := rules.Get(low, high)
		rules.Set(low, high, append(current, rule))
	}
	add(80, 81, "log")
	add(80, 81, "allow")

	names, _ := rules.Get(80, 81)
	fmt.Println(rules.Len(), names)
	// Output: 1 [log allow]
}

func ExampleMap_Delete_foundInLoop() {
	var bookings intervalmap.Map[int, string]
	bookings.Set(9, 11, "standup")
	bookings.Set(10, 12, "review")
	bookings.Set(12, 14, "lunch")

	var canceled []intervalmap.Range[int]
	for span := range bookings.Overlapping(10, 12) {
		canceled = append(canceled, span)
	}
	for _, span := range canceled {
		bookings.Delete(span.Low, span.High)
	}

	for span, name := range bookings.All() {
		fmt.Println(span.Low, span.High, name)
	}
	// Output: 12 14 lunch
}
