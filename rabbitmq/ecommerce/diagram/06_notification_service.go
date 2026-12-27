package main

import "fmt"

// This email says the order was received. Payment may still be running.
func notificationService(order Order) string {
	return fmt.Sprintf("Notification → %s | Simulated email: We received your order", order.ID)
}
