package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"time"
)

//go:embed index.html
var dashboard []byte

type lab struct {
	tracker
	paused  [len(services)]chan struct{}
	publish publishFunc
}

func newLab() *lab {
	return &lab{tracker: tracker{orders: make(map[string]*receipt)}}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

var errOffline = errors.New("RabbitMQ is reconnecting. Retry when ready")

func run() error {
	port := flag.Int("port", 8080, "local dashboard port")
	flag.Parse()
	url := os.Getenv("AMQP_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	l := newLab()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := fmt.Sprintf("127.0.0.1:%d", *port)
	server := &http.Server{Addr: addr, Handler: l.routes(), ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Printf("Order lab at http://%s  |  Ctrl+C to stop", listener.Addr())
	go l.reconnect(ctx, url)
	return server.Serve(listener)
}

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func (l *lab) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard)
	})
	mux.HandleFunc("POST /orders", l.create)
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		stats := struct {
			totals
			Paused    [len(services)]bool
			Connected bool
		}{totals: l.totals, Connected: l.publish != nil}
		for i, gate := range l.paused {
			stats.Paused[i] = gate != nil
		}
		l.mu.Unlock()
		respond(w, http.StatusOK, stats)
	})
	mux.HandleFunc("PUT /services/{name}/{action}", l.control)
	mux.HandleFunc("GET /runs/{prefix}", func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.Atoi(r.URL.Query().Get("count"))
		prefix := r.PathValue("prefix")
		if err != nil || n < 1 || n > 50000 || !validID.MatchString(prefix) {
			http.Error(w, "provide a run prefix and count from 1 to 50000", 400)
			return
		}
		respond(w, http.StatusOK, l.report(prefix, n))
	})
	return mux
}

var validID = regexp.MustCompile("^[a-zA-Z0-9_-]{1,80}$")

func (l *lab) create(w http.ResponseWriter, r *http.Request) {
	var o Order
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&o) != nil || !errors.Is(dec.Decode(new(any)), io.EOF) || !validID.MatchString(o.ID) || o.SKU == "" || o.Quantity < 1 {
		http.Error(w, "expected id, sku and positive integer quantity", 400)
		return
	}
	l.mu.Lock()
	publish := l.publish
	l.mu.Unlock()
	if publish == nil {
		http.Error(w, errOffline.Error(), http.StatusServiceUnavailable)
		return
	}
	if !l.begin(o.ID) {
		http.Error(w, "order ID already submitted", 409)
		return
	}
	// A closed browser tab must not interrupt an in-flight publisher confirm.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
	defer cancel()
	if err := publish(ctx, o); err != nil {
		if errors.Is(err, errOffline) {
			// No publish was attempted. It is safe to retry this ID.
			l.mu.Lock()
			delete(l.orders, o.ID)
			l.mu.Unlock()
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		// An unconfirmed publish may still have reached RabbitMQ. Keep the ID reserved.
		log.Printf("order %s: %v", o.ID, err)
		http.Error(w, "publish unconfirmed", 503)
		return
	}
	l.confirm(o.ID)
	respond(w, http.StatusAccepted, o)
}

func (l *lab) control(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, name := range services {
		if name != r.PathValue("name") {
			continue
		}
		switch r.PathValue("action") {
		case "pause":
			if l.paused[i] == nil {
				l.paused[i] = make(chan struct{})
			}
		case "resume":
			if l.paused[i] != nil {
				close(l.paused[i])
				l.paused[i] = nil
			}
		default:
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	http.NotFound(w, r)
}
