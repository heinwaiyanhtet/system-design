package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const crashCode = 42

func main() {
	// Each worker starts in its own process with its own connection.
	if len(os.Args) == 3 {
		queue := os.Args[2]
		switch os.Args[1] {
		case "A":
			broker.Run(func(ch *amqp.Channel) error { return consumerA(ch, queue) })
		case "B":
			broker.Run(func(ch *amqp.Channel) error { return consumerB(ch, queue) })
		}
		return
	}
	broker.Run(demo)
}

func demo(ch *amqp.Channel) error {
	queue, err := publishOnce(ch)
	if err != nil {
		return err
	}
	defer ch.QueueDelete(queue, false, false, false)
	fmt.Println("1. Publisher   | Sent", order, "once")
	if err := checkQueue(ch, queue, 1); err != nil {
		return err
	}

	err = runWorker("A", queue)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashCode {
		return fmt.Errorf("expected A to crash before ACK, got %v", err)
	}
	// Wait to start B so we can see the message back in the queue.
	if err := checkQueue(ch, queue, 1); err != nil {
		return err
	}
	if err := runWorker("B", queue); err != nil {
		return err
	}
	return checkQueue(ch, queue, 0)
}

func runWorker(name, queue string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], name, queue)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
