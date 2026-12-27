package main

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const order = "ORD-001"

func publishOnce(ch *amqp.Channel) (string, error) {
	// A private name for each run. The queue survives a worker disconnect.
	q, err := ch.QueueDeclare("", true, false, false, false, amqp.Table{
		"x-expires": int32(120000), // Clean up after two idle minutes if interrupted.
	})
	if err != nil {
		return "", err
	}
	err = ch.Publish("", q.Name, true, false, amqp.Publishing{
		MessageId: order,
		Body:      []byte(order),
	})
	return q.Name, err
}

func receive(ch *amqp.Channel, queue string) (amqp.Delivery, error) {
	const autoAck = false
	messages, err := ch.Consume(queue, "", autoAck, false, false, false, nil)
	if err != nil {
		return amqp.Delivery{}, err
	}
	msg, ok := <-messages
	if !ok || msg.MessageId != order || string(msg.Body) != order {
		return amqp.Delivery{}, fmt.Errorf("expected %s", order)
	}
	return msg, nil
}

// Only observe the queue here. RabbitMQ performs the requeue automatically.
func checkQueue(ch *amqp.Channel, queue string, expected int) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		q, err := ch.QueueInspect(queue)
		if err != nil {
			return err
		}
		if q.Messages == expected && q.Consumers == 0 {
			fmt.Printf("   RabbitMQ    | Ready = %d, active consumers = 0\n", q.Messages)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("expected %d ready with no consumers, got %d ready and %d consumers", expected, q.Messages, q.Consumers)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
