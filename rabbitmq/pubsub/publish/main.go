package main

import (
	"log"
	"os"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(publish)
}

func publish(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare("logs", "fanout", true, false, false, false, nil); err != nil {
		return err
	}

	// A fanout exchange sends a copy to every bound queue.
	body := broker.Message(os.Args[1:], "hello")
	err := ch.Publish("logs", "", false, false, amqp.Publishing{
		ContentType: "text/plain",
		Body:        []byte(body),
	})
	if err != nil {
		return err
	}
	log.Printf("Sent %s", body)
	return nil
}
