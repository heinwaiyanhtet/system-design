package main

import (
	"log"
	"os"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(send)
}

func send(ch *amqp.Channel) error {
	q, err := ch.QueueDeclare("hello", true, false, false, false, nil)
	if err != nil {
		return err
	}

	// The default exchange routes by queue name.
	body := broker.Message(os.Args[1:], "Hello World!")
	err = ch.Publish("", q.Name, false, false, amqp.Publishing{
		ContentType: "text/plain",
		Body:        []byte(body),
	})
	if err != nil {
		return err
	}
	log.Printf("Sent %s", body)
	return nil
}
