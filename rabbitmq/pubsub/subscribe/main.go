package main

import (
	"log"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(subscribe)
}

func subscribe(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare("logs", "fanout", true, false, false, false, nil); err != nil {
		return err
	}

	// Each subscriber gets its own queue, deleted when the connection closes.
	q, err := ch.QueueDeclare("", false, false, true, false, nil)
	if err != nil {
		return err
	}
	if err := ch.QueueBind(q.Name, "", "logs", false, nil); err != nil {
		return err
	}

	messages, err := ch.Consume(q.Name, "", true, false, false, false, nil)
	if err != nil {
		return err
	}
	log.Print("Waiting for logs. Press Ctrl+C to exit.")
	for msg := range messages {
		log.Printf("Received %s", msg.Body)
	}
	return nil
}
