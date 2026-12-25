package slotmap_test

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/slotmap"
)

func ExampleMap() {
	type connection struct {
		peer        string
		idleMinutes int
	}
	var connections slotmap.Map[connection]
	ana := connections.Insert(connection{peer: "ana"})
	ben := connections.Insert(connection{peer: "ben", idleMinutes: 9})
	connections.Delete(ana)

	// The new connection takes the place of the old one, but gets another key.
	cleo := connections.Insert(connection{peer: "cleo", idleMinutes: 9})
	_, found := connections.Get(ana)
	fmt.Println("ana found:", found)

	if active, found := connections.Pointer(cleo); found {
		active.idleMinutes = 0
	}
	for key, candidate := range connections.All() {
		if candidate.idleMinutes < 5 {
			continue
		}
		expired, _ := connections.Delete(key)
		fmt.Println("close", expired.peer)
	}
	_, found = connections.Get(ben)
	fmt.Println("ben found:", found, "left:", connections.Len())
	// Output:
	// ana found: false
	// close ben
	// ben found: false left: 1
}
