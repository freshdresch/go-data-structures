package buzztree_test

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/buzztree"
)

func ExampleMap() {
	var ages buzztree.Map[string, int]
	ages.Set("carol", 41)
	ages.Set("alice", 30)
	ages.Set("bob", 25)

	fmt.Println(ages.Get("alice"))
	for name, age := range ages.All() {
		fmt.Println(name, age)
	}
	// Output:
	// 30
	// alice 30
	// bob 25
	// carol 41
}

func ExampleMap_Prefix() {
	var orders buzztree.Map[string, string]
	orders.Set("tenant-1/orders/7", "shipped")
	orders.Set("tenant-1/orders/8", "open")
	orders.Set("tenant-2/orders/1", "open")

	tenant := orders.Prefix("tenant-1/")
	fmt.Println(tenant.Len())
	for key, state := range tenant.All() {
		fmt.Println(key, state)
	}
	// Output:
	// 2
	// tenant-1/orders/7 shipped
	// tenant-1/orders/8 open
}
