package main

import "fmt"

// Simulate a payment. No card is charged.
func paymentService(order Order) string {
	total := order.Quantity * order.UnitPrice
	return fmt.Sprintf("Payment      → %s | Simulated charge of $%d", order.ID, total)
}
