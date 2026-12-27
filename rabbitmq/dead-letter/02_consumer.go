package main

import (
	"context"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Process one order until it succeeds or reaches the retry limit.
func consume(ctx context.Context, ch *amqp.Channel, q queues, opts options, send publishFunc) error {
	messages, err := ch.Consume(q.main, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, open := <-messages:
			if !open {
				return amqp.ErrClosed
			}
			retries, ok := msg.Headers["retry-count"].(int32)
			if !ok || retries < 0 || msg.MessageId != orderID {
				return fmt.Errorf("unexpected message or missing retry count")
			}
			fmt.Printf("Attempt %d | %s | ", retries+1, msg.MessageId)

			if !opts.fails(int(retries)) {
				fmt.Println("Success. Sending ACK.")
				return msg.Ack(false)
			}
			if int(retries) >= opts.retries {
				fmt.Println("Failed. Retry limit reached.")
				return deadLetter(ctx, ch, q.dead, msg)
			}

			// Confirm the delayed copy before removing the current delivery.
			fmt.Printf("Failed. Retry %d of %d in %s.\n", retries+1, opts.retries, opts.delay)
			if err := send(q.retry, msg.Body, retries+1); err != nil {
				return err
			}
			if err := msg.Ack(false); err != nil {
				return err
			}
		}
	}
}
