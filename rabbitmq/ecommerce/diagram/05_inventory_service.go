package main

import "fmt"

// Simulate a reservation from a shelf with ten books.
func inventoryService(order Order) string {
	stock := 10
	if order.Quantity > stock {
		return fmt.Sprintf("Inventory    → %s | Out of stock", order.ID)
	}
	stock -= order.Quantity
	return fmt.Sprintf("Inventory    → %s | Reserved %d x %s, %d left", order.ID, order.Quantity, order.Item, stock)
}
