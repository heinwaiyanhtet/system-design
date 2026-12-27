package main

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func newQueue(ch *amqp.Channel) (string, error) {
	// A separate queue per run that survives a worker disconnect.
	q, err := ch.QueueDeclare("", true, false, false, false, amqp.Table{
		"x-expires": int32(120000), // Clean up after two idle minutes if interrupted.
	})
	return q.Name, err
}

func publishOnce(ch *amqp.Channel, order string, queue string) error {
	return ch.Publish("", queue, true, false, amqp.Publishing{
		MessageId: order,
		Body:      []byte(order),
	})
}

// Observe the queue. RabbitMQ handles requeueing after the worker disconnects.
func checkQueue(ch *amqp.Channel, queue string, expected int) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		q, err := ch.QueueInspect(queue)
		if err != nil {
			return err
		}
		if q.Messages == expected && q.Consumers == 0 {
			fmt.Printf("  RabbitMQ   | Ready = %d\n", q.Messages)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("expected %d ready with no consumers, got %d ready and %d consumers", expected, q.Messages, q.Consumers)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
