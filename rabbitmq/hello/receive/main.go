package main

import (
	"log"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(receive)
}

func receive(ch *amqp.Channel) error {
	q, err := ch.QueueDeclare("hello", true, false, false, false, nil)
	if err != nil {
		return err
	}

	// With automatic acknowledgements, RabbitMQ considers delivery complete immediately.
	messages, err := ch.Consume(q.Name, "", true, false, false, false, nil)
	if err != nil {
		return err
	}
	log.Print("Waiting for messages. Press Ctrl+C to exit.")
	for msg := range messages {
		log.Printf("Received %s", msg.Body)
	}
	return nil
}
