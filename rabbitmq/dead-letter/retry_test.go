package main

import (
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRetryQueues(t *testing.T) {
	if os.Getenv("RABBITMQ_DLQ_TEST") != "1" {
		t.Skip("set RABBITMQ_DLQ_TEST=1 to test against a running RabbitMQ broker")
	}
	url := os.Getenv("AMQP_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	for _, tc := range []struct {
		name        string
		opts        options
		wantRetries int
		wantDead    int
	}{
		{"always fails", options{fail: 100, failFirst: -1, retries: 3}, 3, 1},
		{"recovers", options{failFirst: 1, retries: 3}, 1, 0},
		{"immediate success", options{fail: 0, failFirst: -1, retries: 3}, 0, 0},
		{"no retries", options{fail: 100, failFirst: -1, retries: 0}, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch, err := conn.Channel()
			if err != nil {
				t.Fatal(err)
			}
			defer ch.Close()
			tc.opts.delay = 100 * time.Millisecond
			q, err := setup(ch, tc.opts.delay)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{q.main, q.retry, q.dead} {
				defer ch.QueueDelete(name, false, false, false)
			}

			// Closing the consumer channel exposes any missing ACK as a requeued order.
			worker, err := conn.Channel()
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			err = run(worker, q, tc.opts)
			closeErr := worker.Close()
			if err != nil {
				t.Fatal(err)
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			if time.Since(start) < time.Duration(tc.wantRetries)*tc.opts.delay-5*time.Millisecond {
				t.Error("finished before the expected retry delay")
			}

			for name, want := range map[string]int{q.main: 0, q.retry: 0, q.dead: tc.wantDead} {
				info, err := ch.QueueInspect(name)
				if err != nil {
					t.Fatal(err)
				}
				if info.Messages != want {
					t.Fatalf("%s has %d messages, want %d", name, info.Messages, want)
				}
			}
			if tc.wantDead == 1 {
				msg, ok, err := ch.Get(q.dead, true)
				if err != nil || !ok {
					t.Fatalf("read dead letter: ok=%t err=%v", ok, err)
				}
				if tc.wantRetries > 0 && msg.Headers["x-first-death-reason"] != "expired" {
					t.Error("expected expiration in the delay queue before rejection")
				}
				if msg.MessageId != orderID || msg.Headers["retry-count"] != int32(tc.wantRetries) || msg.Headers["x-last-death-reason"] != "rejected" {
					t.Fatalf("unexpected dead letter %s with headers %v", msg.MessageId, msg.Headers)
				}
			}
		})
	}
}
