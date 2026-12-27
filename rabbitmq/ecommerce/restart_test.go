package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Opt-in: only the temporary container created by this test is killed.
func TestBrokerRestart(t *testing.T) {
	if os.Getenv("RABBITMQ_RESTART_TEST") != "1" {
		t.Skip("set RABBITMQ_RESTART_TEST=1 to run with Docker")
	}

	// Use a dedicated localhost port so the lab can start before its broker.
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := socket.Addr().String()
	socket.Close()
	name := fmt.Sprintf("orders-restart-test-%d", time.Now().UnixNano())
	docker := func(args ...string) {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, out)
		}
	}
	docker("create", "--name", name, "-p", addr+":5672", "rabbitmq:4.4.2-management-alpine")
	defer docker("rm", "-fv", name)

	url := "amqp://guest:guest@" + addr + "/"
	l := newLab()
	api := l.routes()
	request := func(method, path, body string, status int) string {
		t.Helper()
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		if w.Code != status {
			t.Fatalf("%s returned %d, want %d: %s", path, w.Code, status, w.Body.String())
		}
		return w.Body.String()
	}
	wait := func(label string, condition func(bool, totals) bool) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for {
			var s struct {
				totals
				Connected bool
			}
			if err := json.Unmarshal([]byte(request("GET", "/stats", "", 200)), &s); err != nil {
				t.Fatal(err)
			}
			if condition(s.Connected, s.totals) {
				t.Logf("%s: ready=%v, accepted=%d, processed=%v, complete=%d", label, s.Connected, s.Accepted, s.Processed, s.Complete)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timeout waiting for %s: %+v", label, s)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		l.reconnect(ctx, url)
	}()
	defer func() { cancel(); <-stopped }()
	const order = `{"id":"retry-me","sku":"BOOK","quantity":1}`
	request("POST", "/orders", order, http.StatusServiceUnavailable)
	docker("start", name)
	wait("broker started", func(ready bool, _ totals) bool { return ready })

	// Leave four in flight and eight waiting in each queue.
	for _, name := range services {
		request("PUT", "/services/"+name+"/pause", "", 204)
	}
	for n := 1; n <= 12; n++ {
		body := fmt.Sprintf(`{"id":"batch-%d","sku":"BOOK","quantity":1}`, n)
		request("POST", "/orders", body, http.StatusAccepted)
	}
	wait("confirmed", func(ready bool, s totals) bool { return ready && s.Accepted == 12 && s.Processed == [3]int{} })
	docker("kill", name)
	wait("broker down", func(ready bool, _ totals) bool { return !ready })
	request("POST", "/orders", order, http.StatusServiceUnavailable)
	docker("start", name)
	wait("reconnected", func(ready bool, _ totals) bool { return ready })
	for _, name := range services {
		request("PUT", "/services/"+name+"/resume", "", 204)
	}
	wait("recovered", func(ready bool, s totals) bool { return ready && s.Complete == 12 })
	request("POST", "/orders", order, http.StatusAccepted)
	wait("new order processed", func(ready bool, s totals) bool { return ready && s.Complete == 13 })
	r := l.report("batch", 12)
	if r.Processed != [3]int{12, 12, 12} || r.Duplicates != 0 || r.Accepted != 12 {
		t.Fatalf("incorrect recovery: %+v", r)
	}

	// Remove every binding on the disposable broker. A positive publisher
	// confirm alone would still allow this unroutable message through.
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range services {
		if err := ch.QueueUnbind(prefix+service, "", exchange, nil); err != nil {
			t.Fatal(err)
		}
	}
	request("POST", "/orders", `{"id":"unrouted","sku":"BOOK","quantity":1}`, http.StatusServiceUnavailable)
	wait("unroutable publish rejected", func(ready bool, s totals) bool { return !ready && s.Accepted == 13 })
	wait("bindings restored", func(ready bool, _ totals) bool { return ready })
	request("POST", "/orders", `{"id":"restored","sku":"BOOK","quantity":1}`, http.StatusAccepted)
	wait("routing verified", func(ready bool, s totals) bool { return ready && s.Complete == 14 })
}
