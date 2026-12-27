package main

import (
	"fmt"
	"net/http"
	"strings"
)

// The customer buys two books at $10 each.
func sendOrder(apiURL string) error {
	order := `{"id":"ORD-001","item":"Book","quantity":2,"unit_price":10}`

	fmt.Println("1  Client         → POST /orders", order)
	response, err := http.Post(apiURL+"/orders", "application/json", strings.NewReader(order))
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusAccepted {
		return fmt.Errorf("order API returned %s", response.Status)
	}
	return nil
}
