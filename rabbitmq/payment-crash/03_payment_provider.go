package main

import (
	"fmt"
	"net/http"
	"sync"
)

// This local fake provider stays alive while the payment worker restarts.
// Each new charge is exactly $100. No real card or external service is used.
type provider struct {
	mu       sync.Mutex
	requests int
	charges  int
	receipts map[string]string
}

func (p *provider) charge(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests++

	key := r.Header.Get("Idempotency-Key")
	if receipt, found := p.receipts[key]; found {
		fmt.Println("  Provider  → Reused", receipt, "without charging again")
		fmt.Fprint(w, receipt)
		return
	}

	p.charges++
	receipt := fmt.Sprintf("receipt-%d", p.charges)
	if key != "" {
		p.receipts[key] = receipt
	}
	fmt.Println("  Provider  → Simulated $100 charge,", receipt)
	fmt.Fprint(w, receipt)
}
