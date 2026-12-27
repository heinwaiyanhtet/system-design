package main

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Publish only once. This queue must outlive the first worker's connection.
func sendOrder(ch *amqp.Channel) (string, error) {
	q, err := ch.QueueDeclare("", true, false, false, false, amqp.Table{
		"x-expires": int32(120000), // Clean up after two idle minutes if interrupted.
	})
	if err != nil {
		return "", err
	}
	err = ch.Publish("", q.Name, true, false, amqp.Publishing{
		MessageId: "ORD-001",
		Body:      []byte("ORD-001"),
	})
	return q.Name, err
}

// RabbitMQ may need a moment to detect the worker's lost connection.
func waitForRequeue(ch *amqp.Channel, queue string) error {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		q, err := ch.QueueInspect(queue)
		if err != nil {
			return err
		}
		if q.Messages == 1 && q.Consumers == 0 {
			fmt.Println("  RabbitMQ  → 1 order ready again after the crash")
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("order did not return to the queue")
}
