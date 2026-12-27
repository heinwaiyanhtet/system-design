package main

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func deadLetter(ctx context.Context, ch *amqp.Channel, dlq string, msg amqp.Delivery) error {
	// Stop retrying. RabbitMQ forwards the rejected order to the configured DLQ.
	if err := msg.Reject(false); err != nil {
		return err
	}

	// Verify arrival without consuming the evidence.
	for {
		q, err := ch.QueueInspect(dlq)
		if err != nil {
			return err
		}
		if q.Messages > 0 {
			fmt.Printf("ALERT | %s needs investigation. DLQ ready = %d\n", msg.MessageId, q.Messages)
			fmt.Printf("Inspect %s in RabbitMQ Management.\n", dlq)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}
