package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const crashCode = 42

func main() {
	if len(os.Args) == 7 && os.Args[1] == "worker" {
		broker.Run(func(ch *amqp.Channel) error {
			return paymentService(ch, os.Args[2], os.Args[3], os.Args[4], os.Args[5] == "true", os.Args[6] == "true")
		})
		return
	}

	fail := flag.Int("fail", 100, "percent chance of crashing on the first delivery")
	flag.Parse()
	if *fail < 0 || *fail > 100 {
		log.Fatal("-fail must be between 0 and 100")
	}
	// Share the roll so all three experiments have the same failure conditions.
	crash := rand.IntN(100) < *fail
	fmt.Printf("Simulated $100 payment | Crash on first attempt: %t\n", crash)
	broker.Run(func(ch *amqp.Channel) error {
		for _, mode := range []string{"unprotected", "provider-key", "after-save"} {
			if err := experiment(ch, mode, crash); err != nil {
				return err
			}
		}
		return nil
	})
}

func experiment(ch *amqp.Channel, mode string, crash bool) error {
	fmt.Println("\n" + mode)
	dir, err := os.MkdirTemp("", "order-receipts-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	p := &provider{receipts: make(map[string]string)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charge", p.charge)
	server := httptest.NewServer(mux)
	defer server.Close()

	queue, err := sendOrder(ch)
	if err != nil {
		return err
	}
	defer ch.QueueDelete(queue, false, false, false)

	err = runWorker(dir, queue, server.URL, mode, crash, false)
	if crash {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != crashCode {
			return fmt.Errorf("expected worker crash before ACK, got %v", err)
		}
		if err := waitForRequeue(ch, queue); err != nil {
			return err
		}
		err = runWorker(dir, queue, server.URL, mode, false, true)
	}
	if err != nil {
		return err
	}

	q, err := ch.QueueInspect(queue)
	if err != nil {
		return err
	}
	receipt, err := os.ReadFile(filepath.Join(dir, "charge-ORD-001.receipt"))
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Printf("  Result   → Requests: %d | Charged: $%d | Pending: %d\n", p.requests, p.charges*100, q.Messages)
	wantRequests, wantCharges := 1, 1
	if crash && mode != "after-save" {
		wantRequests = 2
	}
	if crash && mode == "unprotected" {
		wantCharges = 2
	}
	if p.requests != wantRequests || p.charges != wantCharges || q.Messages != 0 || q.Consumers != 0 ||
		string(receipt) != fmt.Sprintf("receipt-%d", wantCharges) {
		return errors.New("unexpected provider, receipt or queue state")
	}
	return nil
}

func runWorker(dir, queue, url, mode string, crash, retry bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, exe, "worker", queue, url, mode, strconv.FormatBool(crash), strconv.FormatBool(retry))
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
