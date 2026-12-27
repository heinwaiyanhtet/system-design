package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOrderAPI(t *testing.T) {
	l := newLab()
	publishes := 0
	l.publish = func(ctx context.Context, o Order) error {
		publishes++
		if o.ID == "unconfirmed" {
			return errors.New("no confirmation")
		}
		return nil
	}
	api := l.routes()
	const valid = `{"id":"demo-1","sku":"BOOK","quantity":1}`
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{}`, 400},
		{valid + valid, 400},
		{`{"id":"bad","sku":"BOOK","quantity":-1}`, 400},
		{valid, 202},
		{valid, 409},
		{`{"id":"unconfirmed","sku":"BOOK","quantity":1}`, 503},
	} {
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Errorf("POST %s got %d, want %d", tc.body, w.Code, tc.status)
		}
	}
	if publishes != 2 || l.totals.Accepted != 1 {
		t.Fatalf("%d publishes, %d confirmed", publishes, l.totals.Accepted)
	}
}

func TestRunCountsByOrderAndService(t *testing.T) {
	l := newLab()
	for _, id := range []string{"batch-1", "batch-2", "unrelated"} {
		l.begin(id)
		l.confirm(id)
		l.record(id, 0)
		l.record(id, 1)
	}
	l.record("batch-1", 2)
	l.record("batch-1", 2)
	l.record("unrelated", 2)
	r := l.report("batch", 3)
	if r.Processed != [3]int{2, 2, 1} || r.Accepted != 2 || r.Duplicates != 1 || r.Complete != 1 {
		t.Fatalf("a duplicate or unrelated delivery masked a missing one: %+v", r)
	}
	l.record("batch-2", 2)
	if l.report("batch", 3).Complete != 2 {
		t.Fatal("second order should now be complete")
	}
}

func TestOfflineRetryAndUnknownOutcome(t *testing.T) {
	l := newLab()
	api := l.routes()
	post := func(status int) {
		t.Helper()
		body := strings.NewReader(`{"id":"retry","sku":"BOOK","quantity":1}`)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/orders", body))
		if w.Code != status {
			t.Fatalf("got %d, want %d: %s", w.Code, status, w.Body.String())
		}
	}
	post(503) // Still connecting.
	l.publish = func(context.Context, Order) error { return errOffline }
	post(503) // Lost the connection before submitting.
	l.publish = func(context.Context, Order) error { return context.DeadlineExceeded }
	post(503) // Submitted, but the outcome is unknown.
	l.publish = func(context.Context, Order) error { return nil }
	post(409) // Do not publish a possible duplicate.
	if l.totals.Accepted != 0 {
		t.Fatal("unconfirmed order counted as accepted")
	}
}
