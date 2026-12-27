package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const crashCode = 42

func processOrder(ch *amqp.Channel, queue, order string, failPercent, maxAttempts int) error {
	// Publish outside the retry loop. Every retry must come from RabbitMQ.
	if err := publishOnce(ch, order, queue); err != nil {
		return err
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		worker := "A"
		if attempt%2 == 0 {
			worker = "B"
		}
		fmt.Printf("  Consumer %s | attempt %d | ", worker, attempt)
		err := runWorker(queue, order, failPercent)
		if err == nil {
			return checkQueue(ch, queue, 0)
		}
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != crashCode {
			return fmt.Errorf("worker error: %w", err)
		}

		// Start a replacement only after the broker has requeued the message.
		if err := checkQueue(ch, queue, 1); err != nil {
			return err
		}
	}
	return fmt.Errorf("%s still unacknowledged after %d attempts. Stopping and removing the demo queue", order, maxAttempts)
}

// Each attempt has its own process and RabbitMQ connection.
func runWorker(queue, order string, failPercent int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-fail", strconv.Itoa(failPercent), "worker", queue, order)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
