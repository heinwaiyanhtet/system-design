package main

import (
	"sort"
	"strconv"
	"sync"
	"time"
)

var services = [...]string{"payment", "inventory", "email"}

type Order struct {
	ID       string `json:"id"`
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type receipt struct {
	started    time.Time
	confirmed  bool
	deliveries [len(services)]int
	finished   time.Time
}

type totals struct {
	Accepted   int
	Processed  [len(services)]int
	Complete   int
	Duplicates int
	LastID     string `json:",omitempty"`
}

// This ledger is only for the lifetime of the lab process.
type tracker struct {
	mu     sync.Mutex
	orders map[string]*receipt
	totals totals
}

func (t *tracker) begin(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.orders[id] != nil {
		return false
	}
	t.orders[id] = &receipt{started: time.Now()}
	return true
}

func (t *tracker) confirm(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.orders[id].confirmed = true
	t.totals.Accepted++
	t.totals.LastID = id
}

func (t *tracker) record(id string, service int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.orders[id]
	if r == nil {
		return
	}
	r.deliveries[service]++
	if r.deliveries[service] > 1 {
		t.totals.Duplicates++
		return
	}
	t.totals.Processed[service]++
	for _, n := range r.deliveries {
		if n == 0 {
			return
		}
	}
	r.finished = time.Now()
	t.totals.Complete++
}

type result struct {
	totals
	Expected        int
	ElapsedMS       float64
	CompletionP95MS float64
}

// Check each expected ID separately. Extra deliveries cannot mask a missing order.
func (t *tracker) report(prefix string, count int) result {
	out := result{Expected: count}
	var first, last time.Time
	latencies := make([]time.Duration, 0, count)
	t.mu.Lock()
	for i := 1; i <= count; i++ {
		r := t.orders[prefix+"-"+strconv.Itoa(i)]
		if r == nil {
			continue
		}
		if first.IsZero() || r.started.Before(first) {
			first = r.started
		}
		if r.confirmed {
			out.Accepted++
		}
		for j, n := range r.deliveries {
			if n > 0 {
				out.Processed[j]++
				out.Duplicates += n - 1
			}
		}
		if !r.finished.IsZero() {
			out.Complete++
			latencies = append(latencies, r.finished.Sub(r.started))
			if r.finished.After(last) {
				last = r.finished
			}
		}
	}
	t.mu.Unlock()
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		out.ElapsedMS = float64(last.Sub(first).Microseconds()) / 1000
		out.CompletionP95MS = float64(latencies[(95*len(latencies)-1)/100].Microseconds()) / 1000
	}
	return out
}
