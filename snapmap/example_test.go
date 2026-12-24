package snapmap_test

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/snapmap"
)

func ExampleMap_Update() {
	var stock snapmap.Map[string, int]
	add := func(fruit string, amount int) {
		stock.Update(fruit, func(count int, _ bool) (int, snapmap.Action) {
			if count+amount == 0 {
				return 0, snapmap.Remove
			}
			return count + amount, snapmap.Store
		})
	}

	add("pear", 2)
	add("fig", 1)
	add("apple", 3)
	add("pear", 1)
	add("fig", -1)

	for fruit, count := range stock.All() {
		fmt.Println(fruit, count)
	}
	// Output:
	// apple 3
	// pear 3
}

func ExampleMap_Snapshot() {
	var prices snapmap.Map[string, int]
	prices.Set("apple", 3)
	prices.Set("fig", 5)
	prices.Set("pear", 4)

	snapshot := prices.Snapshot()
	defer snapshot.Close()
	prices.Set("fig", 6)

	for fruit, price := range snapshot.Range("b", "p") {
		fmt.Println("then:", fruit, price)
	}
	price, _ := prices.Get("fig")
	fmt.Println("now: fig", price)
	// Output:
	// then: fig 5
	// now: fig 6
}
