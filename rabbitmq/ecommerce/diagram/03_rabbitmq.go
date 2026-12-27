package main

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const exchange = "diagram.orders"

func setupRabbitMQ(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(exchange, "fanout", false, true, false, false, nil); err != nil {
		return err
	}

	// These are the three arrows from the exchange in the diagram.
	if err := bindQueue(ch, "diagram.payment"); err != nil {
		return err
	}
	if err := bindQueue(ch, "diagram.inventory"); err != nil {
		return err
	}
	return bindQueue(ch, "diagram.email")
}

func bindQueue(ch *amqp.Channel, name string) error {
	// Exclusive queues disappear when this demo closes its connection.
	q, err := ch.QueueDeclare(name, false, true, true, false, nil)
	if err != nil {
		return fmt.Errorf("declare %s: %w", name, err)
	}
	return ch.QueueBind(q.Name, "", exchange, false, nil)
}
